//! `ext:` names: files and other engines' tables as SQL names them (ADR-026), in every build. A node and a page read
//! them with the same listing, footers and reader (`data_files`, `read`); `ext.rs` adds the other engines' tables and the secrets.
use pondra_base::sorts::Sorts;
use crate::data_file::DataFile;
use crate::file_refusals::Said;
use crate::file_types::Columns;
use anyhow::{bail, ensure, Context, Result};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD as B64, Engine};
use datafusion::common::{parsers::CompressionTypeVariant, DataFusionError, GetExt};
use datafusion::datasource::file_format::file_compression_type::FileCompressionType;
use datafusion::datasource::file_format::{csv::CsvFormat, json::JsonFormat, parquet::ParquetFormat, FileFormat};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Schema, SchemaRef};
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::execution::SessionState;
use datafusion::object_store::path::Path;
use datafusion::object_store::{ObjectMeta, ObjectStore};
use datafusion::prelude::{DataFrame, SessionContext};
use datafusion::arrow::array::{Array, AsArray};
use datafusion::arrow::datatypes::{Date32Type, Date64Type};
use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use datafusion::sql::sqlparser::ast::{Expr, TableFactor, Value};
use futures::{StreamExt, TryStreamExt};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

pub use crate::ext_spec::{is, readable, spec, Spec};
pub(crate) use crate::ext_spec::name;

/// The `version` option as a number: the Delta version a read asks for, or None for its latest. Refused by name when it
/// is not a number, so a node and a page say the same words.
pub fn version(spec: &Spec) -> Result<Option<i64>> {
    spec.options.get("version").map(|v| v.parse::<i64>().with_context(|| format!("version is a number, not {v}"))).transpose()
}

/// Might `sql` name files? (A cheap test, before anything is parsed.)
pub fn mentions(sql: &str) -> bool {
    static QUOTED: crate::text::Look = crate::text::Look::new(&["'"], || crate::text::look(r"(?i)'(?:s3|r2|gs|gcs|az|azure|abfss?|https?)://|\b(?:from|join|using)\s+'"));
    let reader = |name: &str| match name.strip_prefix("read_") {
        Some(format) => ["parquet", "csv", "csv_auto", "json", "json_auto", "ndjson", "arrow", "delta", "iceberg"].contains(&format),
        None => ["parquet_scan", "delta_scan", "iceberg_scan"].contains(&name),
    };
    QUOTED.is_match(sql) || crate::text::calls_any(sql, reader)
}

/// The options `file_format` reads for CSV (DuckDB's names). `all_varchar` reads every column as text, with no type
/// inference (`file_format`).
pub(crate) const CSV_OPTIONS: &[&str] = &["header", "delim", "sep", "delimiter", "quote", "escape", "comment", "new_line", "all_varchar", "newlines_in_values"];
/// The options every listing of files takes, on a node.
const LISTING_OPTIONS: &[&str] = &["hive_partitioning", "hive_types", "union_by_name", "columns"];

/// The table a reference to files is: `'s3://…/x.parquet'` or `'sales/*.csv'` (a URL or a path,
/// its format by extension), or `read_parquet(…)`, `read_csv(…)`, `read_json(…)`, `read_delta(…)`,
/// `read_iceberg(…)` with URLs or paths and DuckDB's options by name. Pondra's names come first;
/// DuckDB's (`parquet_scan`, `read_csv_auto`, `read_json_auto`, `read_ndjson`, `delta_scan`,
/// `iceberg_scan`) are the same (ADR-028). None: not files.
pub fn table(t: &TableFactor, formats: &[FormatAdded]) -> Result<Option<String>> {
    let TableFactor::Table { name: n, args, .. } = t else { return Ok(None) };
    let Some(args) = args else {
        let [part] = &n.0[..] else { return Ok(None) };
        let Some(id) = part.as_ident().filter(|i| i.quote_style == Some('\'')) else { return Ok(None) }; // (a name in single quotes: files, as DuckDB reads it)
        let url = through(&id.value);
        let (format, options) = format_of(&url, formats)?;
        return Ok(Some(name(&Spec { urls: vec![url], format, options })));
    };
    let f = n.to_string().to_lowercase();
    // (an installed extension's format: `read_csvw(…)`, step 15-6)
    let added = f.strip_prefix("read_").and_then(|n| formats.iter().find(|a| a.name == n));
    let format = match (reader(&f), added) {
        (Some(format), _) => format,
        (None, Some(a)) => a.name.as_str(),
        (None, None) => return Ok(None),
    };
    let (mut urls, mut options) = (vec![], BTreeMap::new());
    let a = crate::text::own_args(&f, &args.args)?;
    for e in a.given {
        urls.extend(strings(e).with_context(|| format!("{f}: files are a string or a list of them"))?.iter().map(|u| through(u)));
    }
    for (name, e) in a.named {
        let value = match (name.to_lowercase().as_str(), e) {
            ("columns" | "hive_types" | "types", Expr::Dictionary(d)) => d.iter().map(|c| Ok(format!("{} {}", crate::text::quoted(&c.key.value), literal(&c.value)?))).collect::<Result<Vec<_>>>().map(|c| c.join(", ")),
            ("types", _) => return Err(given(format!("{f}: types names each column's type in a struct, types => {{'zip': 'VARCHAR'}} (DuckDB's list form isn't read)"))),
            _ => literal(e),
        };
        options.insert(name.to_lowercase(), value.with_context(|| format!("{f}: {name} is a value"))?);
    }
    if urls.is_empty() {
        return Err(given(format!("{f}: which files? {f}('s3://bucket/path/*.{format}')")));
    }
    // (a name's compression, when the call doesn't give one: `read_csv('x.csv.gz')`; the files of a list must agree on it)
    if !options.contains_key("compression") {
        let named = urls.iter().map(|u| name_options(format, u)).collect::<Result<Vec<_>>>()?;
        if !named.windows(2).all(|w| w[0] == w[1]) {
            return Err(given(format!("{f}: the files are compressed differently ({}): read each with its own {f}, or give compression => … for all of them", urls.join(", "))));
        }
        options.extend(named.into_iter().next().unwrap_or_default());
    }
    let known: Vec<&str> = match (format, added) {
        ("csv", _) => [CSV_OPTIONS, LISTING_OPTIONS, &["types", "compression"][..]].concat(),
        ("json", _) => [LISTING_OPTIONS, &["types", "compression", "format"][..]].concat(),
        (_, Some(a)) => LISTING_OPTIONS.iter().copied().chain(a.options.iter().map(String::as_str)).collect(),
        (f, None) => crate::table_formats::named(f).map_or_else(|| LISTING_OPTIONS.to_vec(), |t| t.options.to_vec()),
    };
    if let (Some(a), Some(u)) = (added, urls.iter().find(|u| compression_of(u).is_some())) {
        return Err(given(format!("{u}: {} files are read as they are, not compressed: name the file without its .{}", a.name, path_of(u).rsplit('.').next().unwrap_or_default())));
    }
    if crate::table_formats::is(format) && urls.len() != 1 {
        return Err(crate::codes::coded("0A000", format!("{f}: one table at a time; name each table in a statement of its own")));
    }
    if let Some(k) = options.keys().find(|k| !known.contains(&k.as_str())) {
        return Err(given(format!("{f} has no option {k}: {}", known.join(", "))));
    }
    if options.contains_key("types") {
        if options.contains_key("columns") {
            return Err(given(format!("{f}: types and columns: columns names every column's type, so types would do nothing")));
        }
        if options.get("all_varchar").is_some_and(|v| v != "false") {
            return Err(given(format!("{f}: types and all_varchar => true: one is enough (all_varchar reads every column as text)")));
        }
    }
    Ok(Some(name(&Spec { urls, format: format.into(), options })))
}

/// The name a FROM's files go by where it gives them none, as DuckDB has it: a file's own up to its first dot
/// (`'sales/Orders.v2.csv'` is `orders`), a pattern of files as it is written (`"sales/*.csv"`), a reader's (`read_csv(…)` is
/// `read_csv`), a table's of an attached catalog. None for what isn't files.
pub(crate) fn called(t: &TableFactor, outside: &[(String, Attached)], formats: &[FormatAdded]) -> Option<String> {
    let TableFactor::Table { name, args, alias: None, .. } = t else { return None };
    match &name.0[..] {
        [f] if args.is_some() => {
            let f = f.to_string().to_lowercase();
            (reader(&f).is_some() || f.strip_prefix("read_").is_some_and(|n| formats.iter().any(|a| a.name == n))).then_some(f)
        }
        [file] => {
            let file = &file.as_ident().filter(|i| i.quote_style == Some('\''))?.value;
            if glob_at(file).is_some() {
                return Some(file.clone());
            }
            let path = path_of(file);
            let own = path.trim_end_matches('/').rsplit('/').next()?.split('.').next()?;
            (!own.is_empty()).then(|| own.to_string())
        }
        [catalog, .., t] if args.is_none() => {
            let catalog = crate::text::ident(catalog.as_ident()?);
            outside.iter().any(|(n, _)| *n == catalog).then(|| t.as_ident().map(crate::text::ident)).flatten()
        }
        _ => None,
    }
}

/// The format a built-in read function reads (`read_csv` and DuckDB's `read_csv_auto`: csv), None for any other name.
pub(crate) fn reader(f: &str) -> Option<&'static str> {
    Some(match f {
        "read_parquet" | "parquet_scan" => "parquet",
        "read_csv" | "read_csv_auto" => "csv",
        "read_json" | "read_json_auto" | "read_ndjson" => "json",
        "read_arrow" => "arrow",
        "read_delta" | "delta_scan" => "delta",
        "read_iceberg" | "iceberg_scan" => "iceberg",
        _ => return None,
    })
}

/// Is `url` a web address (`http://` or `https://`, in any case)? Only one has a query and a fragment: a `?` or `#` in any
/// other name is a mark of the file's own (`a#b.csv`, `day?.csv`).
fn web(url: &str) -> bool {
    let lower = url.to_ascii_lowercase();
    lower.starts_with("http://") || lower.starts_with("https://")
}

/// A name's lower-case path: no query or fragment, so a web address's ending is its file's.
fn path_of(url: &str) -> String {
    let path = if web(url) { url.split(['?', '#']).next().unwrap_or(url) } else { url };
    path.to_lowercase()
}

/// Compressed text's name endings and the compression each means (`x.csv.gz` is gzip-ed CSV): DataFusion's names.
const ENDINGS: [(&str, &str); 4] = [("gz", "gzip"), ("zst", "zstd"), ("bz2", "bzip2"), ("xz", "xz")];

/// A lower-case path without its compression ending, and the compression the ending names (`x.csv.gz` is (`x.csv`,
/// gzip)). A name ending in anything else is all its own format.
fn unwrapped(path: &str) -> (&str, Option<&'static str>) {
    match path.rsplit_once('.') {
        Some((stem, end)) => match ENDINGS.iter().find(|(e, _)| *e == end) {
            Some((_, compression)) => (stem, Some(*compression)),
            None => (path, None),
        },
        None => (path, None),
    }
}

/// The compression a file's name says (`.gz`, `.zst`, `.bz2`, `.xz`), as DataFusion names it: every name that is read
/// or written goes through here, through `format_of`, `name_options` or `table`.
pub(crate) fn compression_of(url: &str) -> Option<&'static str> { unwrapped(&path_of(url)).1 }

/// The reader options a file's name gives its format: `compression` for a CSV or JSON file whose name ends in one
/// (`x.csv.gz`). Parquet and Arrow are compressed inside the file, not by its name, so a name that says otherwise is
/// refused with that said; any other format's name gives none.
pub(crate) fn name_options(format: &str, url: &str) -> Result<BTreeMap<String, String>> {
    let Some(compression) = compression_of(url) else { return Ok(BTreeMap::new()) };
    match format {
        "csv" | "json" => Ok(BTreeMap::from([("compression".to_string(), compression.to_string())])),
        "parquet" | "arrow" => {
            let end = path_of(url).rsplit('.').next().unwrap_or_default().to_string();
            Err(given(format!("{url}: {format} files are compressed inside the file, so a name ending in .{end} isn't read as one: name the file without it")))
        }
        _ => Ok(BTreeMap::new()),
    }
}

/// A file's format by its extension (a glob's too: `*.parquet`), before any compression's ending (`x.csv.gz` is CSV, gzip-ed),
/// with the options its name gives (`name_options`).
pub(crate) fn format_of(url: &str, formats: &[FormatAdded]) -> Result<(String, BTreeMap<String, String>)> {
    if url.starts_with("kafka://") {
        return Ok(("kafka".into(), BTreeMap::new())); // (a topic)
    }
    if is_blob(url) {
        return Err(given(format!("{url}: a bare blob: name has no extension, so it says no format: read the tab's file with read_csv('…'), read_json('…') or read_parquet('…')")));
    }
    let path = path_of(url);
    let stem = unwrapped(&path).0;
    let (format, mut options) = match stem.rsplit('.').next().unwrap_or_default() {
        "parquet" | "pq" => ("parquet", BTreeMap::new()),
        "csv" => ("csv", BTreeMap::new()),
        "tsv" => ("csv", BTreeMap::from([("delim".to_string(), "\t".to_string())])),
        "json" | "ndjson" | "jsonl" => ("json", BTreeMap::new()),
        "arrow" | "feather" | "ipc" => ("arrow", BTreeMap::new()), // (Arrow's file format: IPC with a footer)
        // (an installed extension's format, by the endings its files' names have: step 15-6)
        end if formats.iter().any(|a| a.suffixes.iter().any(|s| s == end)) => {
            let a = formats.iter().find(|a| a.suffixes.iter().any(|s| s == end)).expect("found");
            if compression_of(url).is_some() {
                return Err(given(format!("{url}: {} files are read as they are, not compressed: name the file without its .{}", a.name, path.rsplit('.').next().unwrap_or_default())));
            }
            return Ok((a.name.clone(), BTreeMap::new()));
        }
        _ => return Err(given(format!("{url}: which format? name files by their extension (.parquet, .csv, .json, .arrow; compressed: .csv.gz, .json.zst), or read them with read_parquet(…), read_csv(…), read_json(…) or read_arrow(…)"))),
    };
    options.extend(name_options(format, url)?);
    Ok((format.into(), options))
}

/// A compression as a `compression` option or a name says it (`gzip` or `gz`, `zst`, `GZIP`, …): DataFusion's variant, and
/// UNCOMPRESSED for none (`""`, `uncompressed`). Anything else is refused by its name.
pub(crate) fn compression_named(c: &str) -> Result<CompressionTypeVariant> {
    Ok(match c.to_ascii_lowercase().as_str() {
        "" | "uncompressed" => CompressionTypeVariant::UNCOMPRESSED,
        "gzip" | "gz" => CompressionTypeVariant::GZIP,
        "zstd" | "zst" => CompressionTypeVariant::ZSTD,
        "bzip2" | "bz2" => CompressionTypeVariant::BZIP2,
        "xz" => CompressionTypeVariant::XZ,
        other => return Err(given(format!("compression {other}: gzip, zstd, bzip2 or xz (or uncompressed)"))),
    })
}

/// The compression a reader's or a writer's `compression` option names; UNCOMPRESSED when it has none.
pub(crate) fn compression_in(options: &BTreeMap<String, String>) -> Result<CompressionTypeVariant> {
    compression_named(options.get("compression").map_or("", String::as_str))
}

/// The compression a CSV or JSON file is read through: the spec's `compression`, which is its name's ending or the option the
/// call gave. gzip and zstd are read in every form (`unpacked`), bzip2 and xz by DataFusion where the server is built
/// (`datafusion/compression`, the `server` feature): a page refuses those by name.
pub(crate) fn compression(spec: &Spec) -> Result<FileCompressionType> {
    let variant = compression_in(&spec.options)?;
    decoded_here(variant, cfg!(feature = "server"), &spec.urls)?;
    Ok(variant.into())
}

/// A read call refused for what it was given (its files, options or their values): 22023, as Postgres refuses a bad
/// argument, not XX000 (audit 10-31 L12's siblings).
fn given(message: String) -> anyhow::Error { crate::codes::coded("22023", message) }

/// Whether a file compressed with `variant` can be read where `decoders` says DataFusion's are built: refused 0A000 (a feature
/// this form lacks) when not, naming the files and the forms that read them.
fn decoded_here(variant: CompressionTypeVariant, decoders: bool, urls: &[String]) -> Result<()> {
    match crate::unpacked::anywhere(variant) || decoders {
        true => Ok(()),
        false => Err(crate::codes::coded("0A000", format!("{}: a page reads CSV and JSON compressed by gzip or zstd; bzip2 and xz are read by the server, the shell and `pondra sql`", urls.join(", ")))),
    }
}

/// A path as it is read: one that starts with a connection's name (`'@drop/sales/*.csv'`) at its files' URL, any other as
/// written.
fn through(path: &str) -> String {
    #[cfg(feature = "lake")]
    if let Some(url) = crate::connections::place(path) {
        return url;
    }
    path.to_string()
}

/// A URL's scheme, if it names one Pondra reads (not a path on this machine).
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (the node's readers call it; a page's build doesn't yet)
pub(crate) fn scheme(url: &str) -> Option<&str> {
    if is_blob(url) {
        return Some("blob");
    }
    let s = url.split_once("://")?.0;
    let sim = cfg!(all(feature = "doors", any(test, feature = "sim"))) && s == "sim"; // (a sim cluster's bucket: `sim::store`)
    (sim || ["s3", "r2", "gs", "gcs", "az", "azure", "abfs", "abfss", "http", "https", "kafka", "file", "cn"].contains(&s)).then_some(s) // (cn: a connection's files, `connections::SCHEME`)
}

pub use crate::lake_files::is_blob;

/// The one name DataFusion reads a blob URL by: `blob:///` and the URL in base64url (no padding), which has no `/`, `*`
/// or `[` for a path or a glob to read. `blob_of` gives the URL back, and `ext::register` reads it through the page's
/// blob store (`blob_with`).
pub fn stand_in(blob: &str) -> String { format!("blob:///{}", B64.encode(blob)) }

/// The blob URL a stand-in names (`stand_in`'s inverse): None for any other name.
pub fn blob_of(stand_in: &str) -> Option<String> {
    let url = String::from_utf8(B64.decode(stand_in.strip_prefix("blob:///")?).ok()?).ok()?;
    is_blob(&url).then_some(url)
}

/// Where a URL's glob starts (`*`, `[`; `?` too, but not in a web address: its query). A blob URL has none: its `[` (an IPv6
/// origin's) is its address's.
pub(crate) fn glob_at(u: &str) -> Option<usize> {
    if is_blob(u) {
        return None;
    }
    let query = !web(u); // (a web address's `?` is its query)
    u.char_indices().find(|(_, c)| *c == '*' || *c == '[' || (*c == '?' && query)).map(|(i, _)| i)
}

/// An address as a URL's parser reads it whole. A URL ends its path at `?` and `#`, which in any address but a web one are the
/// name's own (`s3://b/a#b.csv`), so they are escaped: cut there, a read would take another file and COPY would write over it.
pub(crate) fn address(u: &str) -> std::borrow::Cow<'_, str> {
    if web(u) || is_blob(u) || !u.contains("://") {
        return u.into();
    }
    u.replace('#', "%23").replace('?', "%3F").into()
}

/// COPY's target as DataFusion's writers parse it: an address whole (`address`), and a path with a glob's marks by its URL, as
/// DataFusion would split them off as a glob.
#[cfg_attr(not(feature = "lake"), allow(dead_code))] // (the node's COPY calls it)
pub(crate) fn target(to: &str) -> Result<String> {
    if to.contains("://") || glob_at(to).is_none() {
        return Ok(address(to).into_owned());
    }
    let end = if to.ends_with('/') { "/" } else { "" }; // (a folder)
    Ok(format!("{}{end}", plain(to)?.get_url()))
}

/// A URL as DataFusion lists it, its glob split off (DataFusion splits only paths' globs). A blob URL is listed by its stand-in.
pub(crate) fn listing_url(u: &str) -> Result<ListingTableUrl> {
    if is_blob(u) {
        return Ok(ListingTableUrl::parse(stand_in(u))?);
    }
    let Some(at) = glob_at(u) else { return Ok(ListingTableUrl::parse(address(u))?) };
    let cut = u[..at].rfind('/').map_or(0, |j| j + 1);
    let (prefix, glob) = u.split_at(cut);
    // (the folder is read as a URL's path, escapes decoded; the glob is too, so `a%20b*` matches the names `a b…`)
    let glob = percent_encoding::percent_decode_str(glob).decode_utf8_lossy();
    // (an unclosed `[` is no glob: `a[b.csv` is the name it is, read as a plain file)
    let Ok(pattern) = glob::Pattern::new(&glob) else { return plain(u) };
    if u.contains("://") {
        return Ok(ListingTableUrl::try_new(url::Url::parse(&address(prefix))?, Some(pattern))?);
    }
    Ok(ListingTableUrl::parse(u)?) // (a path: DataFusion splits its glob, the same pattern)
}

/// A name as a plain URL, with no glob split off: a file's path (as given, or from this folder) or an address as it is.
fn plain(u: &str) -> Result<ListingTableUrl> {
    if u.contains("://") {
        return Ok(ListingTableUrl::try_new(url::Url::parse(&address(u))?, None)?);
    }
    // (what a URL's parser takes for its own, escaped; it takes a `..` out itself)
    const MARKS: &percent_encoding::AsciiSet = &percent_encoding::CONTROLS.add(b' ').add(b'"').add(b'#').add(b'%').add(b'<').add(b'>').add(b'?').add(b'\\').add(b'`').add(b'{').add(b'}');
    let path = std::path::absolute(u)?.to_string_lossy().replace(std::path::MAIN_SEPARATOR, "/");
    let url = format!("file:///{}", percent_encoding::utf8_percent_encode(path.trim_matches('/'), MARKS));
    Ok(ListingTableUrl::try_new(url::Url::parse(&url)?, None)?)
}

/// Does `sql` name a table of files (`names`)? (A cheap test, before anything is parsed.)
pub fn mentioned(sql: &str) -> bool { NAMES.is_match(sql) }

/// A quoted `ext:` name (`names`, `mentioned`).
static NAMES: crate::text::Look = crate::text::Look::new(&["ext:"], || regex::Regex::new(r#""(ext:[A-Za-z0-9_-]+)""#).expect("a regex"));

/// The tables of files named in `sql` (after `routines::expand`).
pub fn names(sql: &str) -> Vec<String> {
    let mut out: Vec<String> = NAMES.captures_iter(sql).map(|c| c[1].to_string()).collect();
    out.sort();
    out.dedup();
    out
}

/// A name as SQL writes it, in double quotes (`"a"`; a quote inside doubled).
fn strings(e: &Expr) -> Option<Vec<String>> {
    match e {
        Expr::Array(a) => a.elem.iter().map(|e| literal(e).ok()).collect(),
        e => Some(vec![literal(e).ok()?]),
    }
}

fn literal(e: &Expr) -> Result<String> {
    match e {
        Expr::Value(v) => match &v.value {
            Value::SingleQuotedString(s) | Value::DoubleQuotedString(s) => Ok(s.clone()),
            Value::Number(n, _) => Ok(n.to_string()),
            Value::Boolean(b) => Ok(b.to_string()),
            v => bail!("{v}"),
        },
        Expr::Identifier(i) => Ok(i.value.clone()), // (true, false written bare)
        e => bail!("{e}"),
    }
}

/// Another engine's tables, attached (`ATTACH 'url' AS name (TYPE delta | iceberg, …)`): one
/// table read as `name`, a folder of them as `name.table` and `name.folder.table`, or an Iceberg
/// REST catalog's as `name.namespace.table`. Kept in the catalog (`o/`): every node reads them.
#[derive(Serialize, Deserialize, Clone)]
pub struct Attached {
    pub kind: String,
    pub url: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub options: BTreeMap<String, String>,
    /// The connection it was attached over (`ATTACH shop`), whose url and options it reads as they are now: kept beside them,
    /// which are what they were when it was attached (a node of a build before connections reads those).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connection: Option<String>,
    /// A branch's copy of its base's attachment, not yet bound here (`branch::copied`). Read-only: an attachment over a
    /// connection that waits is marked here too (`ext::read_attached`), so it waits with its connection.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub waiting: bool,
}

/// The table of files a name of an attached catalog is (None: not one of theirs).
pub fn attached_table(all: &[(String, Attached)], parts: &[String]) -> Result<Option<String>> {
    let Some((_, a)) = all.iter().find(|(n, _)| *n == parts[0]) else { return Ok(None) };
    if a.waiting {
        return Err(crate::branch::attachment_waits(&parts[0]));
    }
    let rest = &parts[1..];
    if a.kind == "kafka" {
        let [topic] = rest else { bail!("{}: a Kafka cluster's topics are {0}.topic", parts[0]) };
        return Ok(Some(name(&Spec { urls: vec![format!("{}/{topic}", a.url.trim_end_matches('/'))], format: "kafka".into(), options: BTreeMap::new() })));
    }
    if a.kind == "share" {
        let (schema, t) = match rest {
            [t] => ("public", t),
            [s, t] => (s.as_str(), t),
            _ => bail!("{}: a share's tables are {0}.schema.table", parts[0]),
        };
        let options = BTreeMap::from([("share".to_string(), a.options.get("share").cloned().unwrap_or_default()), ("schema".to_string(), schema.to_string()), ("table".to_string(), t.clone())]);
        return Ok(Some(name(&Spec { urls: vec![a.url.clone()], format: "share".into(), options })));
    }
    let endpoint = endpoint(a);
    let spec = match endpoint {
        Some(endpoint) => {
            let (ns, t) = match rest {
                [t] => ("default", t),
                [ns, t] => (ns.as_str(), t),
                _ => bail!("{}: a REST catalog's tables are {0}.namespace.table", parts[0]),
            };
            let mut options = BTreeMap::from([("namespace".to_string(), ns.to_string()), ("table".to_string(), t.clone())]);
            if a.options.contains_key("endpoint") {
                options.insert("warehouse".into(), a.url.clone());
            }
            options.insert("catalog".into(), parts[0].clone()); // (the attachment's name: its settings, `catalogs::open`)
            Spec { urls: vec![endpoint.trim_end_matches('/').to_string()], format: "iceberg".into(), options }
        }
        None => Spec { urls: vec![std::iter::once(a.url.trim_end_matches('/')).chain(rest.iter().map(String::as_str)).collect::<Vec<_>>().join("/")], format: a.kind.clone(), options: BTreeMap::new() },
    };
    Ok(Some(name(&spec)))
}

/// An attached Iceberg catalog's REST endpoint, if it has one.
pub fn endpoint(a: &Attached) -> Option<String> {
    a.options.get("endpoint").cloned().or_else(|| a.url.starts_with("http").then(|| a.url.clone())).map(|e| e.trim_end_matches('/').to_string())
}

/// How a Spec's format and options read its files (CSV's options are CSV_OPTIONS, DuckDB's names), on a node and in a page.
/// Parquet is read with the session's Parquet options (`PONDRA_SQL_OPTIONS`, a page's plain strings), so they reach every
/// file read this way: `ParquetFormat::default()` ignored them. `default_table_options()`, not `table_options()`: the
/// latter is fixed when the session is built, and a later `SET` never reaches it.
pub(crate) fn file_format(spec: &Spec, state: &dyn datafusion::catalog::Session) -> Result<Arc<dyn FileFormat>> {
    let o = |k: &str| spec.options.get(k).map(String::as_str);
    let byte = |k: &str, v: &str| -> Result<u8> { v.bytes().next().filter(|_| v.len() == 1).with_context(|| format!("{k} is one character, not {v:?}")) };
    Ok(match spec.format.as_str() {
        "parquet" => Arc::new(ParquetFormat::default().with_options(state.default_table_options().parquet)),
        // (a guessed JSON: no `columns` declared, no `union_by_name` (COPY INTO's, which leaves a late key out), and no STRUCT in
        // `types`, which may leave fields out on purpose: the reader is strict at every depth or at none)
        "json" => {
            let guessed = !spec.options.contains_key("columns") && o("union_by_name").is_none_or(|v| v == "false") && o("types").is_none_or(|t| !["STRUCT(", "STRUCT<"].iter().any(|s| t.to_uppercase().contains(s)));
            let whole = whole_json(spec)?;
            Arc::new(crate::file_numbers::Json { format: JsonFormat::default().with_file_compression_type(compression(spec)?), guessed, whole, said: Said::of(&spec.options) })
        }
        "arrow" => Arc::new(datafusion::datasource::file_format::arrow::ArrowFormat),
        "csv" => {
            let mut f = CsvFormat::default().with_has_header(o("header").is_none_or(|h| h != "false")).with_file_compression_type(compression(spec)?);
            if o("all_varchar").is_some_and(|v| v != "false") {
                f = f.with_schema_infer_max_rec(0); // (no inference: every column is text, as DuckDB's all_varchar reads it)
            }
            if let Some(d) = o("delim").or(o("sep")).or(o("delimiter")) {
                f = f.with_delimiter(byte("delim", d)?);
            }
            if let Some(q) = o("quote") {
                f = f.with_quote(byte("quote", q)?);
            }
            if let Some(e) = o("escape") {
                f = f.with_escape(Some(byte("escape", e)?));
            }
            if let Some(c) = o("comment") {
                f = f.with_comment(Some(byte("comment", c)?)); // (lines starting with it are skipped)
            }
            match o("new_line") {
                None | Some("\n" | "\r\n" | "\\n" | "\\r\\n") => {} // (either, as read)
                Some("\r" | "\\r") => f = f.with_terminator(Some(b'\r')),
                Some(t) => return Err(given(format!("new_line is \\n, \\r\\n or \\r, not {t:?}"))),
            }
            if let Some(n) = o("newlines_in_values") {
                f = f.with_newlines_in_values(n != "false"); // (a value over lines: the file is read whole, no range of it cut)
            }
            Arc::new(crate::file_numbers::Csv { format: f, said: Said::of(&spec.options) })
        }
        f => match state.config().get_extension::<Formats>().and_then(|added| added.0.get(f).cloned()) {
            Some(added) => (added.make)(&spec.options.iter().filter(|(k, _)| added.options.contains(k)).map(|(k, v)| (k.clone(), v.clone())).collect())?,
            None => return Err(given(format!("files as {f}: parquet, csv, json, arrow, or a format an installed extension adds"))),
        },
    })
}

/// Whether a JSON spec's files are read whole, for their objects aren't one a line: DuckDB's `format` names it. `array` and
/// `unstructured` are; `newline_delimited` is not, and `auto` (or none) means that the files show an object a line (`file_shape::settled`).
fn whole_json(spec: &Spec) -> Result<bool> {
    match spec.options.get("format").map(String::as_str) {
        None | Some("auto" | "newline_delimited") => Ok(false),
        Some("array" | "unstructured") => Ok(true),
        Some(t) => Err(given(format!("format is auto, newline_delimited, array or unstructured, not {t:?}"))),
    }
}

/// A file format an installed extension adds (step 15-6): its name (`read_<name>(…)` and `STORED AS <name>` read it), the
/// endings of its files' names (`'x.csvw'` is read as it), the options it takes, and one line on it.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct FormatAdded {
    pub name: String,
    #[serde(default)]
    pub suffixes: Vec<String>,
    #[serde(default)]
    pub options: Vec<String>,
    #[serde(default)]
    pub about: String,
}

/// A word an installed extension's file format, its files' endings and its options are: lower-case letters, digits and `_`,
/// starting with a letter.
pub fn word_ok(word: &str) -> bool { word.starts_with(|c: char| c.is_ascii_lowercase()) && word.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_') }

/// The file formats installed extensions add, as the extension host gives them (`extension::INSTALLED_EXTENSIONS` lists them, `ext_host::EXT_HOST` loads them): what
/// lists them, and, where a part can run (a node; a page has none before 1.1, X3 in the plan), what loads one into a session.
#[derive(Default)]
pub struct FormatHost {
    lists: Option<for<'a> fn(&'a crate::store::Lake) -> futures::future::BoxFuture<'a, Result<Vec<FormatAdded>>>>,
    loads: Option<for<'a> fn(&'a crate::store::Lake, &'a SessionContext, &'a str) -> futures::future::BoxFuture<'a, Result<()>>>,
}

impl crate::registry::Section for FormatHost {
    const NAME: &'static str = "installed file formats";
}

impl FormatHost {
    pub fn lists(&mut self, f: for<'a> fn(&'a crate::store::Lake) -> futures::future::BoxFuture<'a, Result<Vec<FormatAdded>>>) { self.lists = Some(f) }
    pub fn loads(&mut self, f: for<'a> fn(&'a crate::store::Lake, &'a SessionContext, &'a str) -> futures::future::BoxFuture<'a, Result<()>>) { self.loads = Some(f) }
}

/// The file formats the lake's installed extensions add (step 15-6): what `read_<format>(…)` and a path's ending name.
pub async fn installed_formats(lake: &crate::store::Lake) -> Result<Vec<FormatAdded>> {
    match crate::registry::get().find::<FormatHost>().and_then(|h| h.lists) {
        Some(lists) => lists(lake).await,
        None => Ok(vec![]),
    }
}

/// `ctx`, ready to read or write files of `format` when an installed extension adds it (step 15-6): its part loaded, and the
/// format in the session's `Formats`, which `file_format` reads. A built-in format, or one no extension adds, leaves `ctx`
/// as it is (`file_format` names what it reads). Where no part can run, a format an extension adds is refused by name.
pub async fn formats_into(lake: &crate::store::Lake, ctx: &SessionContext, format: &str) -> Result<()> {
    if reader(&format!("read_{format}")).is_some() || crate::table_formats::is(format) || ["kafka", "share"].contains(&format) {
        return Ok(());
    }
    if ctx.state().config().get_extension::<Formats>().is_some_and(|f| f.0.contains_key(format)) {
        return Ok(());
    }
    let host = crate::registry::get().find::<FormatHost>();
    match host.and_then(|h| h.loads) {
        Some(loads) => loads(lake, ctx, format).await,
        None if installed_formats(lake).await?.iter().any(|f| f.name == format) => {
            Err(crate::codes::coded("0A000", format!("{format} is a file format an installed extension adds, and this build runs no extension (a lean build leaves their host out, and a page's comes after 1.0: X3 in the plan): {}", crate::codes::IN_THE_STANDARD_BUILD)))
        }
        None => Ok(()),
    }
}

/// What makes DataFusion's format of an extension's file format for a read's options (the format's own, as given).
pub type MakeFormat = Arc<dyn Fn(&BTreeMap<String, String>) -> Result<Arc<dyn FileFormat>> + Send + Sync>;

/// The file formats installed extensions add, as a session has them (step 15-6, set by `formats_into` before a
/// read of one): each by its name, with the ending its files' names have (a folder's files of the format), the options that
/// are the format's own, and what makes DataFusion's format of it.
#[derive(Default, Clone)]
pub struct Formats(pub BTreeMap<String, Added>);

/// One of `Formats`.
#[derive(Clone)]
pub struct Added {
    pub suffix: String,
    pub options: Vec<String>,
    pub make: MakeFormat,
}

// ---------------------------------------------------------------- one listing, one reader

/// A file a spec names, as every form lists it: the session's store for it, the URL it was listed under, and its
/// listing (its name, size, time and e-tag), asked for at `asked` (`wall_ms`).
pub struct Found {
    pub store: Arc<dyn ObjectStore>,
    pub url: ListingTableUrl,
    pub object: ObjectMeta,
    pub asked: i64,
}

impl Found {
    /// The file's whole URL, as it is written (`file:///x`, `s3://b/x`, `mem:///files/x`).
    pub fn full(&self) -> String {
        let root = self.url.object_store();
        format!("{}/{}", root.as_str().strip_suffix('/').unwrap_or(root.as_str()), self.object.location)
    }

    /// The file's folders as text (`part_of`).
    pub fn part(&self) -> String { part_of(&folders(&self.url, &self.object)) }
}

/// Folders as text, `k=v/…`, as `DataFile::part` holds them and `read_files` reads them.
pub fn part_of(folders: &[(String, String)]) -> String { folders.iter().map(|(k, v)| format!("{k}={v}")).collect::<Vec<_>>().join("/") }

/// Where a file of the name `raw` is kept (`listed`'s `places`) outside the lake's own files: at that path.
pub fn outside(raw: &str) -> Vec<Path> { Path::parse(raw).ok().into_iter().collect() }

/// The files a spec names, listed as every form lists them: a folder (`…/`) gives its files of the spec's format, and a glob
/// matches the whole path below its folder (`*` within a name, `**` across folders, `key=value` folders too). Sorted by name,
/// so every node lists them in one order. A URL's store must be in the session already (a node registers it with its secret:
/// `ext::register`; a page has `mem://`). `places` says where a file of the very name written is kept, which is read too, beside
/// what the name matches as a glob; a URL with no files is `none(url)`'s error, or allowed when it gives None.
pub async fn listed(state: &SessionState, spec: &Spec, places: &(dyn Fn(&str) -> Vec<Path> + Sync), none: impl Fn(&str) -> Option<anyhow::Error>) -> Result<Vec<Found>> {
    let mut state = state.clone(); // (a copy: the caller's session keeps its own listing)
    let mut found = vec![];
    for u in &spec.urls {
        let url = listing_url(u)?;
        // (DataFusion matches a glob without the path's `key=value` parts, so `g/*/*.csv` left out `g/k=1/a.csv` and `g/*.csv` took
        // it in: the folder is listed whole, and the glob matched over the whole path below it. `*` stays within a name, `**` doesn't)
        let glob = url.get_glob().clone();
        state.config_mut().options_mut().execution.listing_table_ignore_subdirectory = glob.is_none(); // (a folder named alone: its own files)
        let within = glob::MatchOptions { case_sensitive: true, require_literal_separator: true, require_literal_leading_dot: false };
        let store = state.runtime_env().object_store(&url)?;
        let ending = state.config().get_extension::<Formats>().and_then(|f| f.0.get(&spec.format).map(|a| a.suffix.clone())).unwrap_or_else(|| spec.format.clone()); // (an extension's format: its files' ending)
        let wanted = if u.ends_with('/') { format!(".{ending}{}", compression(spec)?.get_ext()) } else { String::new() }; // (a folder: its files of that format, compressed as it is)
        let named = glob.as_ref().map(|_| places(&raw_of(&url))).unwrap_or_default(); // (the file of that very name: `q[1].csv`, which its glob doesn't match)
        let (mut objects, asked): (Vec<(ListingTableUrl, ObjectMeta)>, _) = (vec![], crate::clock::wall_ms() as i64);
        for at in kept_at(&url, places)? {
            let list = async { at.list_all_files(&state, store.as_ref(), &wanted).await?.try_collect().await };
            let mut there: Vec<ObjectMeta> = match list.await {
                // (asked after the file itself, which isn't there)
                Err(e) if glob.is_none() && !u.ends_with('/') && crate::store_says::lists_nothing(&e.to_string()) => vec![],
                Err(e) if crate::store_says::lists_nothing(&e.to_string()) => return Err(crate::codes::coded("0A000", format!("{u}: this web server doesn't list its files: name each one"))),
                there => there?,
            };
            if let Some(g) = &glob {
                // (a file's name below its folder, and for one a lake keeps with a mark escaped, the name it was put under)
                let below = |name: &str, folder: &Path| g.matches_with(name.strip_prefix(folder.as_ref()).unwrap_or_default().trim_start_matches('/'), within);
                let put_as = |o: &ObjectMeta| Some(percent_encoding::percent_decode_str(o.location.as_ref()).decode_utf8().ok()?.into_owned()).filter(|n| *n != o.location.as_ref() && places(n).contains(&o.location));
                there.retain(|o| below(o.location.as_ref(), at.prefix()) || named.contains(&o.location) || put_as(o).is_some_and(|n| below(&n, url.prefix())));
            }
            there.retain(|o| !crate::lake_files::hidden(o.location.as_ref(), at.prefix().as_ref())); // (as `files('…')` lists)
            objects.extend(there.into_iter().map(|o| (at.clone(), o)));
            if glob.is_none() && !u.ends_with('/') && !objects.is_empty() {
                break; // (one file, found)
            }
        }
        if objects.is_empty() {
            if let Some(e) = none(u) {
                return Err(e);
            }
        }
        found.extend(objects.into_iter().map(|(url, object)| Found { store: store.clone(), url, object, asked }));
    }
    found.order_by(|a, b| a.object.location.cmp(&b.object.location)); // (every node lists them in one order)
    Ok(found)
}

/// A URL's path as the name it says, its escapes decoded, a glob's text after its folder.
fn raw_of(url: &ListingTableUrl) -> String {
    let prefix = url.prefix().as_ref().to_string();
    match url.get_glob() {
        Some(g) if prefix.is_empty() => g.as_str().to_string(),
        Some(g) => format!("{prefix}/{}", g.as_str()),
        None => prefix,
    }
}

/// Where what `url` names (a file, or the folder of a glob or a folder's files) is kept: at its address, and elsewhere when `places`
/// says its name has another spelling there (a lake keeps `x#y/` escaped).
fn kept_at(url: &ListingTableUrl, places: &(dyn Fn(&str) -> Vec<Path> + Sync)) -> Result<Vec<ListingTableUrl>> {
    let own = ListingTableUrl::try_new(url.get_url().clone(), None)?;
    let end = if own.is_collection() { "/" } else { "" };
    let mut out = vec![];
    for at in places(own.prefix().as_ref()).iter().filter(|at| *at != own.prefix()) {
        out.push(crate::scan::listed(&format!("{}{at}{end}", url.object_store().as_str()))?);
    }
    out.insert(0, own);
    Ok(out)
}

/// The columns of a listing's files (`inferred`): every Parquet and Arrow file's, which say them, else those of the ones that are `looked` at.
pub async fn schema_of(state: &SessionState, spec: &Spec, found: &[Found]) -> Result<Columns> {
    let format = file_format(spec, state)?;
    let store = found.first().context("no files")?.store.clone();
    let files = if matches!(spec.format.as_str(), "parquet" | "arrow") { found.iter().collect() } else { crate::file_shape::looked(found) };
    let files: Vec<ObjectMeta> = files.into_iter().map(|f| f.object.clone()).collect();
    let columns = inferred(format.as_ref(), state, &store, &files).await.map_err(|e| unread(e, &spec.format)).with_context(|| format!("reading {}", spec.urls.join(", ")))?;
    // (Parquet and Arrow files say their columns' types; every other format's are guessed from a sample, an extension's too)
    Ok(if matches!(spec.format.as_str(), "parquet" | "arrow") { columns } else { Columns { schema: blanks_as_text(columns.schema), ..columns } })
}

/// A column the sample found only blanks or nulls in, as text: Arrow's CSV reader gives NULL for every value of a `Null` column,
/// whatever it holds, and its JSON reader refuses the first one that isn't null.
fn blanks_as_text(s: SchemaRef) -> SchemaRef {
    if !s.fields().iter().any(|f| *f.data_type() == DataType::Null) {
        return s;
    }
    let text = |f: &FieldRef| if *f.data_type() == DataType::Null { Arc::new(f.as_ref().clone().with_data_type(DataType::Utf8)) } else { f.clone() };
    Arc::new(Schema::new_with_metadata(s.fields().iter().map(text).collect::<Vec<_>>(), s.metadata().clone()))
}

/// The files' columns (`column_types::outside`), as `noted` reads them.
pub async fn inferred(format: &dyn FileFormat, state: &dyn datafusion::catalog::Session, store: &Arc<dyn ObjectStore>, files: &[ObjectMeta]) -> Result<Columns> {
    let columns = noted(format, state, store, files).await?;
    Ok(Columns { schema: crate::column_types::outside(columns.schema), ..columns })
}

/// What a file that isn't of its format is told, a cut or an empty one too: 22P04 (bad_copy_file_format), where the readers' own words have no code (a lake's file
/// that is broken is no slip of the statement's). A store's failure stays its own.
fn unread(e: anyhow::Error, format: &str) -> anyhow::Error {
    let said = crate::codes::words(&e);
    let cut = ["Invalid Parquet file", "Parquet files are at least", "Failed to parse Arrow file", "EOF: "].iter().any(|w| said.contains(w));
    match cut {
        true => crate::codes::coded("22P04", format!("not a {format} file, or one that was cut short")),
        false => e,
    }
}

/// The files' columns, each of the one type that holds every file's (`file_types`). Files whose notes differ (pandas' metadata, each
/// file's own) are read without them.
async fn noted(format: &dyn FileFormat, state: &dyn datafusion::catalog::Session, store: &Arc<dyn ObjectStore>, files: &[ObjectMeta]) -> Result<Columns> {
    if let Some(csv) = crate::file_numbers::csv_format(format) {
        return Ok(csv_schema(csv, state, store, files).await?.into());
    }
    if format.get_ext() != "arrow" {
        match format.infer_schema(state, store, files).await {
            Err(e) if files.len() > 1 && ["conflicting metadata", "Fail to merge schema"].iter().any(|m| e.to_string().contains(m)) => {}
            r => return Ok(r?.into()),
        }
    }
    let arrow = format.get_ext() == "arrow";
    let of = |f: &ObjectMeta| {
        let f = f.clone();
        async move {
            let read = async {
                let schema = if arrow { arrow_file_schema(store, &f).await? } else { None };
                anyhow::Ok(match schema {
                    Some(schema) => schema,
                    None => format.infer_schema(state, store, std::slice::from_ref(&f)).await?.as_ref().clone(), // (an Arrow stream too)
                })
            };
            let schema = if arrow { crate::file_shape::kept_columns(state, &f, "arrow".into(), read).await? } else { read.await? };
            anyhow::Ok((f.location.filename().unwrap_or_default().to_string(), schema))
        }
    };
    let mut each: Vec<(String, Schema)> = futures::stream::iter(files.iter().map(of).collect::<Vec<_>>()).buffered(32).try_collect().await?;
    if each.len() == 1 {
        return Ok(Arc::new(each.remove(0).1).into());
    }
    Ok(crate::file_types::stored(&each))
}

/// The columns of CSV files, as what is looked at of each shows them (`file_shape::look`).
async fn csv_schema(csv: &CsvFormat, state: &dyn datafusion::catalog::Session, store: &Arc<dyn ObjectStore>, files: &[ObjectMeta]) -> datafusion::error::Result<SchemaRef> {
    let mut each = vec![];
    for f in files {
        let how = format!("{:?} {}", csv.options(), files.len());
        each.push(crate::file_shape::kept_columns(state, f, how, csv_file_schema(csv, state, store, f, files.len())));
    }
    Ok(Arc::new(crate::file_types::guessed(futures::future::try_join_all(each).await?)))
}

/// The columns of one CSV of so many `files` (`csv_guess`), by its first records and by the lines at its places. What `csv_guess` doesn't
/// read in the first ones is DataFusion's to refuse, in its own words; past them, it is the scan's.
async fn csv_file_schema(csv: &CsvFormat, state: &dyn datafusion::catalog::Session, store: &Arc<dyn ObjectStore>, f: &ObjectMeta, files: usize) -> datafusion::error::Result<Schema> {
    use crate::file_shape::{lines_of, look, over_lines, pieces_of, read_at, syntax_of, Look};
    use datafusion::common::parsers::CompressionTypeVariant;
    use datafusion::datasource::file_format::DEFAULT_SCHEMA_INFER_MAX_RECORD;
    use datafusion::object_store::ObjectStoreExt;
    let o = csv.options();
    // (as many as were asked for; no place of a compressed file can be read by itself)
    let look = match o.schema_infer_max_rec.is_none() && o.compression == CompressionTypeVariant::UNCOMPRESSED {
        true => look(f.size, files, o.newlines_in_values != Some(true)),
        false => Look::default(),
    };
    let most = o.schema_infer_max_rec.unwrap_or(DEFAULT_SCHEMA_INFER_MAX_RECORD);
    let header = o.has_header.unwrap_or(true);
    let named = |e: DataFusionError| e.context(format!("Error when processing CSV file {}", f.location));
    let first = async {
        let read = store.get(&f.location).await.map_err(|e| DataFusionError::ObjectStore(Box::new(e)))?;
        let mut pieces = pieces_of(read.into_stream().map_err(|e| DataFusionError::ObjectStore(Box::new(e))).boxed(), csv, f.location.filename().unwrap_or_default())?;
        let (mut guess, mut seen) = (crate::csv_guess::Guess::new(o), vec![]);
        while let Some(g) = &mut guess {
            let piece = pieces.try_next().await?;
            let done = g.feed(piece.as_deref().unwrap_or_default(), piece.is_none(), if look.whole { usize::MAX } else { most }, header);
            seen.extend(piece);
            match done {
                Some(true) => break,
                Some(false) => {}
                None if g.records(header) >= most => break,
                None => guess = None,
            }
        }
        match guess {
            Some(g) => Ok((g.columns(header, most > 0), g.read)),
            None => Ok((csv.infer_schema_from_stream(state, most, futures::stream::iter(seen).map(Ok).chain(pieces)).await?.0, 0)),
        }
    };
    let syntax = syntax_of(o);
    let places = async { read_at(store, &f.location, &look.places).await.map_err(|e| DataFusionError::ObjectStore(Box::new(e))) };
    let ((first, known), places) = futures::try_join!(first, places).map_err(named)?;
    // (past the first records, so none of them is the header, wherever blank lines or comments put it)
    let places = Some(lines_of(places, f.size, known, |b| syntax.ends(b))).filter(|p| !over_lines(p, &syntax)).unwrap_or_default();
    let first = renamed(first, header);
    let more = places.iter().filter_map(|lines| {
        let mut g = crate::csv_guess::Guess::new(o)?;
        g.feed(lines, true, usize::MAX, false)?;
        let columns = g.columns(false, true);
        let fields = first.fields().iter().zip(columns.fields()).map(|(f, g)| f.as_ref().clone().with_data_type(g.data_type().clone()));
        (columns.fields().len() == first.fields().len()).then(|| Schema::new(fields.collect::<Vec<_>>()))
    }).collect::<Vec<_>>();
    Ok(crate::file_types::guessed([first].into_iter().chain(more).collect()))
}

/// `schema` with its columns named as `csv_names` names a CSV's (`header`: its first line is a header).
fn renamed(schema: Schema, header: bool) -> Schema {
    let names = csv_names(schema.fields().iter().map(|f| f.name().clone()).collect(), header);
    let fields: Vec<FieldRef> = schema.fields().iter().zip(names).map(|(f, n)| Arc::new(f.as_ref().clone().with_name(n))).collect();
    Schema::new_with_metadata(fields, schema.metadata().clone())
}

/// A CSV's column names as DuckDB names them: `column0`, `column1`, … with no header line, the number padded with zeros to the width of
/// the last (`column00` to `column11`). With one, the names trimmed, a blank one `column<i>` the same way, and a name an earlier column
/// has (letters' case aside) gets `_1`, `_2`, … (the first not taken), so `a,a,a_1` is `a, a_1, a_1_1`.
pub(crate) fn csv_names(names: Vec<String>, header: bool) -> Vec<String> {
    let width = names.len().saturating_sub(1).to_string().len();
    let mut out: Vec<String> = vec![];
    for (i, n) in names.into_iter().enumerate() {
        let base = Some(n.trim().to_string()).filter(|n| header && !n.is_empty()).unwrap_or_else(|| format!("column{i:0width$}"));
        let mut name = base.clone();
        let mut k = 0;
        while out.iter().any(|o| o.to_lowercase() == name.to_lowercase()) {
            k += 1;
            name = format!("{base}_{k}");
        }
        out.push(name);
    }
    out
}

/// The schema with the types `types` names replaced (`read_csv`'s and `read_json`'s `types`): the other columns stay as
/// inferred. A name the files don't have is refused, naming it and the columns they have, unless `later`: a JSON key may
/// first come after the sample, so it is added with its type.
pub fn retyped(schema: &SchemaRef, types: &[(String, DataType)], later: bool) -> Result<SchemaRef> {
    let mut fields: Vec<FieldRef> = schema.fields().iter().cloned().collect();
    for (name, t) in types {
        let Some(at) = fields.iter().position(|f| f.name() == name) else {
            if later {
                fields.push(Arc::new(Field::new(name, t.clone(), true)));
                continue;
            }
            let columns: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
            return Err(crate::codes::coded("42703", format!("types names {name}, which the files don't have: their columns are {}", columns.join(", "))));
        };
        fields[at] = Arc::new(fields[at].as_ref().clone().with_data_type(t.clone()));
    }
    Ok(Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())))
}

/// Each CSV file's column names, from its first line, 32 files at once: a small request a file, as Parquet's footers are read, and kept
/// with those (`Header`). An empty file has none. Files whose first lines are the same bytes have the same names, so one of them is
/// parsed. A line that may not end where it seems to (it holds a quote, or is longer than what is read), a file compressed or with
/// comments, and one on a server that gives no part of a file, is each parsed by itself.
async fn headers(state: &SessionState, spec: &Spec, found: &[Found]) -> Result<Vec<Vec<String>>> {
    use datafusion::execution::cache::cache_manager::CachedFileMetadataEntry;
    use datafusion::object_store::ObjectStoreExt;
    const HEAD: u64 = 4096;
    let kept = state.runtime_env().cache_manager.get_file_metadata_cache();
    let how: Vec<(String, String)> = CSV_OPTIONS.iter().chain(&["compression"]).filter_map(|o| Some((o.to_string(), spec.options.get(*o)?.clone()))).collect();
    let known = |f: &Found| {
        let c = kept.get(&f.object.location).filter(|c| c.is_valid_for(&f.object) && c.meta.e_tag == f.object.e_tag)?;
        c.file_metadata.as_any().downcast_ref::<Header>().filter(|h| h.how == how && h.of == f.full()).map(|h| h.names.clone())
    };
    let mut names: Vec<Option<Vec<String>>> = found.iter().map(known).collect();
    let left: Vec<usize> = (0..found.len()).filter(|&i| names[i].is_none()).collect();
    let plain = !["compression", "quote", "comment", "new_line"].iter().any(|o| spec.options.contains_key(*o));
    let first_line = |f: &Found| {
        let (store, object) = (f.store.clone(), f.object.clone());
        async move {
            if !plain || object.size == 0 {
                return None;
            }
            let head = store.get_range(&object.location, 0..object.size.min(HEAD)).await.ok()?;
            let end = head.iter().position(|b| *b == b'\n').or((head.len() as u64 == object.size).then_some(head.len()));
            end.map(|end| head.slice(..end)).filter(|l| !l.contains(&b'"') && !l.trim_ascii().is_empty())
        }
    };
    let lines: Vec<_> = futures::stream::iter(left.iter().map(|&i| first_line(&found[i])).collect::<Vec<_>>()).buffered(32).collect().await;
    let mut seen = HashMap::new();
    let parsed: Vec<usize> = left.iter().zip(&lines).map(|(&i, l)| l.as_ref().map_or(i, |l| *seen.entry(l).or_insert(i))).collect(); // (whose names each file's are)
    let mut alone = spec.clone();
    alone.options.insert("all_varchar".into(), "true".into()); // (the names alone: no row is read for a type)
    let format = file_format(&alone, state)?;
    let each: Vec<_> = left.iter().zip(&parsed).filter(|(i, p)| i == p).map(|(&i, _)| {
        let (format, state, store, object) = (format.clone(), state.clone(), found[i].store.clone(), found[i].object.clone());
        async move {
            let s = noted(format.as_ref(), &state, &store, std::slice::from_ref(&object)).await?.schema; // (its names are `csv_names`')
            anyhow::Ok((i, s.fields().iter().map(|f| f.name().clone()).collect()))
        }
    }).collect();
    let own: HashMap<usize, Vec<String>> = futures::stream::iter(each).buffered(32).try_collect().await?;
    for (i, p) in left.into_iter().zip(parsed) {
        let object = &found[i].object;
        kept.put(&object.location, CachedFileMetadataEntry::new(object.clone(), Arc::new(Header { of: found[i].full(), how: how.clone(), names: own[&p].clone() })));
        names[i] = Some(own[&p].clone());
    }
    Ok(names.into_iter().flatten().collect())
}

/// A CSV file's column names and the options they were read with, kept in the session's cache of footers until the file changes (the
/// cache goes by a file's path in its bucket, so the header says whose it is).
struct Header {
    of: String,
    how: Vec<(String, String)>,
    names: Vec<String>,
}

impl datafusion::execution::cache::cache_manager::FileMetadata for Header {
    fn as_any(&self) -> &dyn std::any::Any { self }
    fn memory_size(&self) -> usize { self.of.len() + self.how.iter().map(|(k, v)| 48 + k.len() + v.len()).sum::<usize>() + self.names.iter().map(|n| 24 + n.len()).sum::<usize>() }
    fn extra_info(&self) -> datafusion::common::HashMap<String, String> { Default::default() }
}

/// The headers with a name that differs from the first file's only in its letters' case spelled as the first file spells it: `ID,X` beside
/// `id,x` holds the same columns.
fn one_spelling(mut own: Vec<Vec<String>>) -> Vec<Vec<String>> {
    let Some(first) = own.iter().find(|h| !h.is_empty()).cloned() else { return own };
    for h in own.iter_mut().filter(|h| **h != first) {
        for at in 0..h.len() {
            if let Some(f) = first.iter().find(|f| f.to_lowercase() == h[at].to_lowercase()).filter(|f| !h.contains(f)) {
                h[at] = f.clone();
            }
        }
    }
    own
}

/// The columns of CSV files whose headers differ, by name: each header's files (their first 16) guessed on their own, a
/// column of several guesses as the type that holds them (`file_types`).
async fn by_header(state: &SessionState, spec: &Spec, found: &[Found], own: &[Vec<String>]) -> Result<SchemaRef> {
    let (format, store) = (file_format(spec, state)?, found.first().context("no files")?.store.clone());
    let mut groups: Vec<(&[String], Vec<ObjectMeta>)> = vec![]; // (in the files' order)
    for (f, h) in found.iter().zip(own).filter(|(_, h)| !h.is_empty()) {
        match groups.iter_mut().find(|(g, _)| *g == h.as_slice()) {
            Some((_, files)) => files.push(f.object.clone()),
            None => groups.push((h.as_slice(), vec![f.object.clone()])),
        }
    }
    let mut each = vec![];
    for (header, files) in &groups {
        let guessed = inferred(format.as_ref(), state, &store, &files[..files.len().min(16)]).await.with_context(|| format!("reading {}", spec.urls.join(", ")))?.schema;
        each.push(Schema::new(header.iter().zip(guessed.fields()).map(|(name, f)| f.as_ref().clone().with_name(name)).collect::<Vec<_>>()));
    }
    Ok(blanks_as_text(Arc::new(crate::file_types::guessed(each))))
}

/// An Arrow IPC file's schema, from its footer (two small reads), or None for a stream. DataFusion reads a file
/// fetched as a stream as if it were one, taking the 64-byte padding arrow-rs writes after the magic for the
/// schema's length ("Unable to read IPC message schema"), on a page and on a bucket alike.
async fn arrow_file_schema(store: &Arc<dyn ObjectStore>, f: &ObjectMeta) -> Result<Option<Schema>> {
    use datafusion::arrow::ipc;
    use datafusion::object_store::ObjectStoreExt;
    const MAGIC: &[u8] = b"ARROW1";
    if f.size < 18 {
        return Ok(None); // (the magic and its padding, the footer's length, the magic again)
    }
    let tail = store.get_range(&f.location, f.size - 10..f.size).await?;
    if &tail[4..] != MAGIC {
        return Ok(None);
    }
    let length = ipc::reader::read_footer_length(tail[..].try_into()?)? as u64;
    ensure!(length + 10 <= f.size, "{} is not an Arrow file: its footer is longer than it", f.location);
    let footer = store.get_range(&f.location, f.size - 10 - length..f.size - 10).await?;
    let footer = ipc::root_as_footer(&footer).map_err(|e| anyhow::anyhow!("{} is not an Arrow file: {e}", f.location))?;
    let schema = footer.schema().with_context(|| format!("{} is an Arrow file with no schema", f.location))?;
    Ok(Some(ipc::convert::fb_to_schema(schema)))
}

/// A NULL's folder, as Hive, Spark, pyarrow and Polars name it.
pub const NULL_FOLDER: &str = "__HIVE_DEFAULT_PARTITION__";

/// A folder's value as written (percent-escaped where a path can't hold a character), or None
/// for a NULL's folder.
pub(crate) fn hive_value(v: &str) -> Option<String> {
    if v == NULL_FOLDER {
        return None;
    }
    let (b, mut out, mut i) = (v.as_bytes(), Vec::with_capacity(v.len()), 0);
    while i < b.len() {
        match (b[i], v.get(i + 1..i + 3).and_then(|h| u8::from_str_radix(h, 16).ok())) {
            (b'%', Some(c)) => (out.push(c), i += 3),
            (c, _) => (out.push(c), i += 1),
        };
    }
    Some(String::from_utf8_lossy(&out).into_owned())
}

/// A folder key's type: whole numbers, numbers, dates, or text.
fn hive_type(values: &[String]) -> &'static str {
    let all = |ok: fn(&str) -> bool| !values.is_empty() && values.iter().all(|v| ok(v));
    if all(|v| v.parse::<i64>().is_ok()) {
        "Int64"
    } else if all(|v| v.parse::<f64>().is_ok_and(f64::is_finite)) {
        "Float64"
    } else if all(|v| v.len() == 10 && chrono::NaiveDate::parse_from_str(v, "%Y-%m-%d").is_ok()) {
        "Date32"
    } else {
        "Utf8"
    }
}

/// The Hive-style folders (`day=2026-09-28/`) a file sits in below its listed folder, as (key, value) pairs.
pub fn folders(url: &ListingTableUrl, object: &ObjectMeta) -> Vec<(String, String)> {
    let rest = object.location.as_ref().strip_prefix(url.prefix().as_ref()).unwrap_or_default();
    rest.split('/').filter_map(|s| s.split_once('=')).map(|(k, v)| (k.to_string(), v.to_string())).collect()
}

/// The keys of Hive-style folders (`day=2026-09-28/`) the files sit in, each with its type: as declared in
/// `hive_types`, else by what all its values are. Found unless the spec turns them off (`hive_partitioning`), and
/// when asked for, every file must be in such folders. A key that is one of `columns`, or a key before it
/// (`a=1/a=2/f.csv`), is refused.
pub fn keys(found: &[Found], spec: &Spec, hive_types: &[FieldRef], columns: &[(String, String)]) -> Result<Vec<(String, String)>> {
    // Hive-style folders (`day=2026-09-28/`): each a column, the same in every file's path, typed
    // by what all its values are (as Spark, DuckDB and Polars do).
    // Found unless turned off (DuckDB's and Spark's default); when asked for, every file has them.
    let asked = spec.options.get("hive_partitioning").map(|v| v != "false" && v != "0").or((!hive_types.is_empty()).then_some(true));
    let names: Vec<Vec<String>> = if asked == Some(false) { vec![] } else { found.iter().map(|f| folders(&f.url, &f.object).into_iter().map(|(k, _)| k).collect()).collect() };
    let same = names.windows(2).all(|w| w[0] == w[1]);
    if !same && asked == Some(true) {
        return Err(given(format!("{}: files in other folders than {} (hive_partitioning)", spec.urls.join(", "), names[0].join("/"))));
    }
    let folder_keys = if same { names.first().cloned().unwrap_or_default() } else { vec![] };
    let mut out: Vec<(String, String)> = vec![];
    for (i, k) in folder_keys.iter().enumerate() {
        if columns.iter().chain(&out).any(|(c, _)| c == k) {
            return Err(crate::codes::coded("42701", format!("{k} is a folder's key and a column in the files")));
        }
        let values: Vec<String> = found.iter().filter_map(|f| hive_value(folders(&f.url, &f.object).get(i)?.1.as_str())).collect();
        let typed = hive_types.iter().find(|f| f.name() == k).map(|f| crate::answer::type_name(f.data_type()));
        out.push((k.clone(), typed.unwrap_or_else(|| hive_type(&values).into())));
    }
    Ok(out)
}

/// The rows of these files (each its full URL, its folders, `k=v/…`, as `DataFile::part` writes them, and its columns in
/// its own order when they aren't the table's, `[]` when they are) as `schema`, read by DataFusion's listing tables a folder
/// at a time, each folder's keys as its value, cast to the schema's types. Files that hold the same columns in the same
/// order are read together; a CSV file's columns are its header's, a column it lacks NULL under `union_by_name`.
/// A CSV's and a JSON file's columns whose type is said (`columns`, `types`) and is no number are read as texts and cast as SQL casts
/// them (`leaves::of_text`): Arrow's readers moved `2024-03-01 00:00:00+02` to UTC's clock, took the TIME `093000` for a count, and refused
/// `yes` and `2 Jan 2024`. One whose type was inferred (`csv_schema`) is written as they read it, and stays theirs.
pub async fn read_files(ctx: &SessionContext, files: &[(&str, &str, &[String])], schema: &SchemaRef, spec: &Spec) -> Result<DataFrame> {
    use datafusion::datasource::listing::{ListingOptions, ListingTable, ListingTableConfig};
    use datafusion::prelude::{cast, ident, lit};
    let part_keys = |part: &str| -> Vec<(String, String)> { part.split('/').filter_map(|s| s.split_once('=')).map(|(k, v)| (k.to_string(), v.to_string())).collect() };
    let folder_keys: Vec<String> = files.first().map(|&(_, part, _)| part_keys(part).into_iter().map(|(k, _)| k).collect()).unwrap_or_default();
    let fields: Vec<FieldRef> = schema.fields().iter().filter(|f| !folder_keys.contains(f.name())).cloned().collect();
    let stored = crate::answer::schema(&fields.iter().map(|f| (f.name().clone(), crate::answer::type_name(f.data_type()))).collect::<Vec<_>>())?; // (as the files hold it)
    let mut in_files = if spec.format == "parquet" { Arc::new(datafusion::arrow::datatypes::Schema::new(fields)) } else { stored };
    // (`columns` declares them all, `types` those it names, `"at" TIMESTAMP`, COPY INTO's among them)
    let said = Said::of(&spec.options);
    let guessed = |f: &Field| said.guessed(f.name());
    // (a type said that is no number is read as the text the file writes, and cast as SQL casts it: a CSV's list too, and each value
    // inside a JSON list or object)
    let written = |f: &Field| match (spec.format.as_str(), f.data_type()) {
        _ if guessed(f) => None,
        ("csv", t) if t.is_nested() || crate::leaves::worded(t) => Some(DataType::Utf8),
        ("json", t) => crate::leaves::in_texts(t),
        _ => None,
    };
    let read_as = |f: &Field| written(f).unwrap_or_else(|| match (spec.format.as_str(), f.data_type()) {
        ("csv", DataType::Date32) if guessed(f) => DataType::Date64, // (a DATE that the sample guessed is read with its time, which `Days` refuses: Arrow's reader drops it without a word)
        ("csv" | "json", t) if t.is_decimal() => DataType::Utf8, // (its number's text, for `file_numbers::Number`)
        ("json", t) if t.is_integer() && !guessed(f) => DataType::Utf8, // (1.9 is 2, as a cast rounds it: Arrow's reader refuses it)
        (_, t) => t.clone(),
    });
    if in_files.fields().iter().any(|f| read_as(f) != *f.data_type()) {
        in_files = Arc::new(Schema::new(in_files.fields().iter().map(|f| f.as_ref().clone().with_data_type(read_as(f))).collect::<Vec<_>>()));
    }
    // (a file named twice, `['*.csv', 'a.csv']`, is read twice, as a Parquet file is and as DuckDB does: one listing table reads
    // it once, so on one node its rows came once, and spread over a cluster twice)
    let mut times: HashMap<&str, usize> = HashMap::new();
    let mut by_folder: BTreeMap<(&str, &[String], usize), Vec<&str>> = BTreeMap::new();
    for &(path, part, own) in files {
        let nth = times.entry(path).and_modify(|n| *n += 1).or_default();
        by_folder.entry((part, own, *nth)).or_default().push(path);
    }
    let state = ctx.state();
    let format = file_format(spec, &state)?;
    let mut reads: Vec<(&str, SchemaRef, Vec<ListingTableUrl>)> = vec![]; // (files read together: their folder, their columns as they hold them, in their order)
    for ((part, own, _), paths) in by_folder {
        let urls = paths.iter().map(|p| crate::scan::listed(p)).collect::<datafusion::error::Result<Vec<_>>>()?;
        if spec.format != "arrow" {
            let field = |c: &String| in_files.field_with_name(c).cloned().unwrap_or_else(|_| Field::new(c, DataType::Utf8, true));
            let held = if own.is_empty() { in_files.clone() } else { Arc::new(Schema::new(own.iter().map(field).collect::<Vec<_>>())) };
            reads.push((part, held, urls));
            continue;
        }
        // (an Arrow file says its columns itself: files that hold the same ones are read together. Arrow's reader doesn't cast them,
        // the select below does; the files' notes left out, as the table's columns have none)
        use datafusion::object_store::ObjectStoreExt;
        let store = state.runtime_env().object_store(&urls[0])?;
        let folder = reads.len();
        for u in urls {
            let meta = store.head(u.prefix()).await?;
            let held: SchemaRef = Arc::new(inferred(format.as_ref(), &state, &store, &[meta]).await?.schema.as_ref().clone().with_metadata(Default::default()));
            match reads[folder..].iter_mut().find(|(_, h, _)| *h == held) {
                Some((_, _, same)) => same.push(u),
                None => reads.push((part, held, vec![u])),
            }
        }
    }
    let union = spec.options.get("union_by_name").is_some_and(|v| v != "false");
    let mut out: Option<DataFrame> = None;
    for (part, held, urls) in reads {
        let file = urls[0].prefix().filename().unwrap_or_default().to_string(); // (its name alone: a client isn't told the server's folders)
        let options = ListingOptions::new(format.clone()).with_file_extension("");
        let config = ListingTableConfig::new_with_multi_paths(urls).with_listing_options(options).with_schema(held.clone());
        let table = ListingTable::try_new(config)?;
        let mut df = ctx.read_table(Arc::new(table))?;
        for (k, v) in part_keys(part) {
            df = df.with_column(&k, lit(datafusion::common::ScalarValue::Utf8(hive_value(&v))))?; // (a folder's value, for each of its rows)
        }
        // (a column the file lacks is NULL under `union_by_name`, else refused by name: the reader takes columns by their place)
        let typed = schema.fields().iter().map(|f| {
            let there = held.field_with_name(f.name()).is_ok() || part_keys(part).iter().any(|(k, _)| k == f.name());
            let read = if spec.format == "arrow" { None } else { held.field_with_name(f.name()).ok().map(Field::data_type) };
            let value = match (there, union) {
                (true, _) if spec.format == "csv" && read == Some(&DataType::Date64) => ScalarUDF::from(Days::of(f.name())).call(vec![ident(f.name())]),
                (true, _) if read == Some(&DataType::Utf8) && (f.data_type().is_decimal() || f.data_type().is_integer()) => ScalarUDF::from(crate::file_numbers::Number::of(f.name(), f.data_type())).call(vec![ident(f.name())]),
                (true, _) if read.is_some() && written(f).is_some() => crate::leaves::of_text(ident(f.name()), f.data_type())?,
                (true, _) => ident(f.name()),
                (false, true) => lit(datafusion::common::ScalarValue::Null),
                (false, false) => return Err(crate::codes::coded("42703", format!("{file} has no column {}, which the files beside it have: union_by_name => true gives NULL there", f.name()))),
            };
            Ok(cast(value, f.data_type().clone()).alias(f.name()))
        }).collect::<Result<Vec<_>>>()?;
        let df = df.select(typed)?;
        out = Some(match out {
            Some(o) => o.union(df)?,
            None => df,
        });
    }
    out.context("no files")
}

/// `pondra_days(c)`: the DATEs of a CSV column whose sample held only dates, from its milliseconds. A value with a time of day is
/// refused by name, never cut.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Days {
    signature: Signature,
    column: String,
}

impl Days {
    fn of(column: &str) -> Days { Days { signature: Signature::exact(vec![DataType::Date64], Volatility::Immutable), column: column.to_string() } }
}

impl ScalarUDFImpl for Days {
    fn name(&self) -> &str { "pondra_days" }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, _: &[DataType]) -> datafusion::error::Result<DataType> { Ok(DataType::Date32) }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> datafusion::error::Result<ColumnarValue> {
        const DAY: i64 = 86_400_000;
        let ms = args.args[0].to_array(args.number_rows)?;
        let ms = ms.as_primitive::<Date64Type>();
        if ms.values().iter().any(|t| t % DAY != 0) { // (a NULL's place may hold anything: looked at again below)
            if let Some(at) = (0..ms.len()).find(|&i| ms.is_valid(i) && ms.value(i) % DAY != 0) {
                let c = &self.column;
                let words = format!("column {c} is a DATE by its first rows, and holds {}: name its type, read_csv(…, types => {{'{c}': 'TIMESTAMP'}})", ms.value_as_datetime(at).map(|t| t.to_string()).unwrap_or_default());
                return Err(datafusion::error::DataFusionError::External(Box::new(crate::codes::Violation(words, "22007"))));
            }
        }
        Ok(ColumnarValue::Array(Arc::new(ms.unary::<_, Date32Type>(|t| t.div_euclid(DAY) as i32))))
    }
}

// ---------------------------------------------------------------- one footer, one reader for a node and a page

/// A file as a table's `DataFile`: its rows and exact column ranges when its footer says.
pub fn data_file(path: String, bytes: u64, s: Option<&datafusion::common::Statistics>, schema: &Schema) -> DataFile {
    use datafusion::common::stats::Precision::Exact;
    let Some(s) = s else { return DataFile { path, bytes, rows: bytes / 100, ..Default::default() } }; // (CSV, JSON: rows unknown; about 100 bytes each)
    let (mut stats, mut nulls) = (BTreeMap::new(), Some(vec![]));
    for (f, c) in schema.fields().iter().zip(&s.column_statistics) {
        if let (Exact(lo), Exact(hi), false) = (&c.min_value, &c.max_value, f.data_type().is_floating()) {
            if let (Some(lo), Some(hi)) = (crate::data_file::text(lo), crate::data_file::text(hi)) {
                stats.insert(f.name().clone(), (lo, hi));
            }
        }
        match (&c.null_count, nulls.as_mut()) {
            (Exact(0), _) => {}
            (Exact(_), Some(n)) => n.push(f.name().clone()),
            _ => nulls = None,
        }
    }
    let rows = match s.num_rows { Exact(n) => n as u64, _ => bytes / 100 };
    DataFile { path, bytes, rows, stats, nulls, ..Default::default() }
}

/// Each file a listing found, as a table's `DataFile`. Parquet's footer gives its rows and column ranges (other
/// formats give rows as an estimate from their bytes, and no ranges); `hived` makes its folders' values columns,
/// which a NULL's folder gives no statistics for (DataFusion would take the column for one without NULLs).
/// `as_stored` are the columns whose ranges are kept (a column read as another type keeps none), and `missing`
/// says a declared column the files don't hold is all NULL.
pub async fn data_files(state: &SessionState, format: &Arc<dyn FileFormat>, schema: &SchemaRef, found: Vec<Found>, hived: bool, as_stored: &[String], missing: bool) -> Result<Vec<DataFile>> {
    let parquet = format.get_ext() == "parquet"; // (only a Parquet footer says rows and ranges)
    let stats: Vec<_> = found.into_iter().map(|hit| {
        let (format, schema, state, as_stored) = (format.clone(), schema.clone(), state.clone(), as_stored.to_vec());
        let part = if hived { folders(&hit.url, &hit.object) } else { vec![] };
        async move {
            let full = hit.full(); // (`file:///x`, `s3://b/x`)
            let (store, o, asked) = (hit.store, hit.object, hit.asked);
            let mut starts = vec![];
            let s = if parquet {
                let mut s = format.infer_stats(&state, &store, schema.clone(), &o).await?;
                let footer = footer(&state, &store, &o).await?;
                let unknown = uncounted(&footer);
                starts = crate::manifest::starts(&footer, 256); // (a scan of it is cut there: `morsels`)
                for (_, c) in schema.fields().iter().zip(s.column_statistics.iter_mut()).filter(|(f, _)| unknown.contains(f.name())) {
                    c.null_count = datafusion::common::stats::Precision::Absent;
                }
                Some(s)
            } else {
                None
            };
            let mut f = data_file(full, o.size, s.as_ref(), &schema);
            f.split_offsets = starts;
            f.modified = o.last_modified.timestamp_nanos_opt(); // (its reads open it as listed: `scan::Files`)
            f.version = crate::seen_files::version(&o, asked).filter(|_| parquet).map(|tag| Box::new(crate::data_file::Version { e_tag: tag.into(), store: String::new() })); // (its store's: `ext::resolve`)
            f.stats.retain(|c, _| as_stored.contains(c));
            if missing {
                f.nulls = None; // (a column declared that the files don't hold is all NULL)
            }
            f.part = part_of(&part);
            if parquet && hived {
                let values = part.iter().map(|(k, v)| (k.clone(), hive_value(v))).collect();
                f.outside = Some(Box::new(crate::scan::Outside { values, ..Default::default() })); // (its folders' values, as `scan::read` takes them)
            }
            for (k, v) in part {
                match hive_value(&v) {
                    Some(v) => _ = f.stats.insert(k, (v.clone(), v)),
                    None => f.nulls.iter_mut().for_each(|n| n.push(k.clone())), // (a NULL's folder: `IS NULL` finds it)
                }
            }
            anyhow::Ok(f)
        }
    }).collect();
    futures::stream::iter(stats).buffered(32).try_collect().await
}

/// Columns as SQL declares them (`"id" BIGINT, "name" VARCHAR`): their Arrow fields, as DataFusion types them. The
/// session is the caller's, and its dialect is the one the columns are read in: a node's (`write::declared`), or a
/// page's own.
pub async fn declared(ctx: SessionContext, cols: &str) -> Result<Vec<FieldRef>> {
    ctx.sql(&format!("CREATE TABLE t ({cols})")).await.with_context(|| format!("the columns ({cols})"))?;
    Ok(ctx.table("t").await?.schema().fields().iter().cloned().collect::<Vec<_>>())
}

/// A Parquet file's footer, as `infer_stats` just put it in the cache: no second request.
async fn footer(state: &SessionState, store: &Arc<dyn ObjectStore>, o: &ObjectMeta) -> Result<Arc<datafusion::parquet::file::metadata::ParquetMetaData>> {
    use datafusion::datasource::physical_plan::parquet::metadata::DFParquetMetadata;
    let (cache, skip) = (state.runtime_env().cache_manager.get_file_metadata_cache(), datafusion::parquet::file::metadata::PageIndexPolicy::Skip);
    Ok(DFParquetMetadata::new(store.as_ref(), o).with_file_metadata_cache(Some(cache)).with_page_index_policy(Some(skip)).fetch_metadata().await?)
}

/// The columns of a Parquet file whose footer has statistics of them without a count of their NULLs, which its reader takes for none.
fn uncounted(footer: &datafusion::parquet::file::metadata::ParquetMetaData) -> std::collections::HashSet<String> {
    let columns = footer.row_groups().iter().flat_map(|g| g.columns());
    columns.filter(|c| c.statistics().is_some_and(|s| s.null_count_opt().is_none())).filter_map(|c| c.column_path().parts().first().cloned()).collect()
}

/// A table's columns as `(name, type)`, the types as `answer::type_name` writes them.
pub(crate) fn named(fields: &[FieldRef]) -> Vec<(String, String)> { fields.iter().map(|f| (f.name().clone(), crate::answer::type_name(f.data_type()))).collect() }

/// A table of files, from the spec's listing to its files' footers: its columns (the Hive folders' keys too) and its
/// data files. A node's `resolve` and a page's `register` both call it, so the same files are read the same way on
/// either. Declared columns are the table's: CSV and JSON read their files by them (by position, and by name), Parquet
/// by name. With no file yet, declared columns make an empty table; without them, `none` says what no file is (and
/// gives None when columns are declared, as the caller's words for it). `places` is `listed`'s. The spec returned is
/// `spec` with what its files show (`file_shape::settled`: a CSV's delimiter, comment mark and header line, when not given):
/// the one the rows are read with.
pub async fn files_table(state: &SessionState, spec: &Spec, declared: Option<Vec<FieldRef>>, hive_types: &[FieldRef], types: Option<&[(String, DataType)]>, places: &(dyn Fn(&str) -> Vec<Path> + Sync), none: impl Fn(&str) -> Option<anyhow::Error>) -> Result<Table> {
    let found = listed(state, spec, places, none).await?; // (declared: none yet is an empty table)
    table_of(state, spec, found, declared, hive_types, types).await
}

/// What a table of files is found to be: its columns, its data files, and its spec with what the files show.
pub type Table = (Vec<(String, String)>, Vec<DataFile>, Spec);

/// `files_table` of the files `listed` gave.
pub(crate) async fn table_of(state: &SessionState, spec: &Spec, mut found: Vec<Found>, declared: Option<Vec<FieldRef>>, hive_types: &[FieldRef], types: Option<&[(String, DataType)]>) -> Result<Table> {
    if found.is_empty() {
        return Ok(([named(declared.as_deref().unwrap_or_default()), named(hive_types)].concat(), vec![], spec.clone()));
    }
    let settled = crate::file_shape::settled(state, spec, &mut found).await?;
    let spec = &settled;
    // (several CSV files with headers: each file's columns are where its own header puts them)
    let named_columns = declared.is_none() && found.len() > 1 && spec.format == "csv" && spec.options.get("header").is_none_or(|h| h != "false");
    let own = if named_columns { one_spelling(headers(state, spec, &found).await?) } else { vec![] };
    let differ = own.iter().filter(|h| !h.is_empty()).collect::<std::collections::BTreeSet<_>>().len() > 1;
    // CSV's declared columns are its columns by position, JSON's by name: the readers take them as
    // they are. Parquet's files say their own (for their statistics), read by name as declared.
    let Columns { schema, differ: of_several, apart } = match (&declared, spec.format.as_str()) {
        (Some(d), "csv" | "json") => Columns::from(Arc::new(Schema::new(d.clone()))),
        _ if differ => by_header(state, spec, &found, &own).await?.into(),
        _ => schema_of(state, spec, &found).await?,
    };
    if let (None, Some(e)) = (&declared, apart) {
        return Err(e);
    }
    // `types => {'zip': 'VARCHAR'}` (`read_csv`, `read_json`, DuckDB's): the named columns are read as those types, the rest as inferred.
    // One that names a folder's key (`day=…/`) says its type, as `hive_types` does.
    let keyed: HashSet<String> = match types.is_some() && spec.options.get("hive_partitioning").is_none_or(|v| v != "false" && v != "0") {
        true => found.first().map(|f| folders(&f.url, &f.object).into_iter().map(|(k, _)| k).collect()).unwrap_or_default(),
        false => HashSet::new(),
    };
    let (of_folders, types): (Vec<_>, Vec<_>) = types.unwrap_or_default().iter().cloned().partition(|(name, _)| keyed.contains(name) && schema.field_with_name(name).is_err());
    let hive_types: Vec<FieldRef> = hive_types.iter().cloned().chain(of_folders.into_iter().map(|(name, t)| Arc::new(Field::new(name, t, true)))).collect();
    let schema = if types.is_empty() { schema } else { retyped(&schema, &types, spec.format == "json")? };
    let whole: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();
    // (a Parquet INTERVAL is read without its months: typed as the INTERVAL it is, and refused where it is read, `scan::Renamed`)
    let fields: Vec<FieldRef> = schema.fields().iter().map(|f| match spec.format.as_str() {
        "parquet" => Arc::new(f.as_ref().clone().with_data_type(crate::scan::whole_intervals(f.data_type()))),
        _ => f.clone(),
    }).collect();
    let mut columns = named(declared.as_deref().unwrap_or(&fields[..]));
    // (a column read as another type than the file's: its ranges are the file's type's, so none is kept)
    let as_stored: Vec<String> = match &declared {
        Some(d) => d.iter().filter(|f| schema.field_with_name(f.name()).is_ok_and(|g| g.data_type() == f.data_type())).map(|f| f.name().clone()).collect(),
        None => schema.fields().iter().map(|f| f.name().clone()).collect(),
    };
    let as_stored: Vec<String> = as_stored.into_iter().filter(|c| !of_several.contains(c)).collect();
    let missing = declared.is_some() && spec.format == "parquet" && columns.iter().any(|(c, _)| schema.field_with_name(c).is_err());
    // Hive-style folders (`day=2026-09-28/`): each a column, the keys and types worked out by `keys`.
    let keys = keys(&found, spec, &hive_types, &columns)?;
    columns.extend(keys.iter().cloned());
    let hived = !keys.is_empty();
    let format = file_format(spec, state)?;
    let mut files = data_files(state, &format, &schema, found, hived, &as_stored, missing).await?; // (the listing's files, as a page reads them too)
    if differ {
        for (f, own) in files.iter_mut().zip(own).filter(|(_, own)| !own.is_empty() && *own != whole) {
            f.outside.get_or_insert_with(Default::default).columns = own;
        }
    }
    Ok((columns, files, settled))
}

/// The rows of `files` of a spec, as `schema`: Parquet by `scan::read` (the footers' rows and ranges, the folders'
/// values), every other format by DataFusion's listing tables (`read_files`).
pub async fn read(ctx: &SessionContext, files: &[&DataFile], schema: &SchemaRef, spec: &Spec) -> Result<DataFrame> {
    if spec.format == "parquet" {
        return crate::scan::read(ctx, files, schema, None).await; // (as listed: no second look at each file before it is read)
    }
    let files: Vec<(&str, &str, &[String])> = files.iter().map(|f| (f.path.as_str(), f.part.as_str(), f.outside.as_ref().map_or(&[][..], |o| o.columns.as_slice()))).collect();
    read_files(ctx, &files, schema, spec).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Array, Int64Array};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::object_store::{memory::InMemory, path::Path, ObjectStoreExt, PutPayload};
    const WHOLE: &[String] = &[]; // (a file whose columns are the table's: no own order)

    /// A file that isn't of the format it is read as is the statement's own slip (22P04); a store's failure isn't.
    #[test]
    fn a_file_of_another_format_is_said_plainly() {
        let told = |said: &str| {
            let e = super::unread(anyhow::Error::from(datafusion::error::DataFusionError::Execution(said.into())), "parquet").context("reading x.parquet");
            (crate::codes::of(&e), crate::codes::words(&e))
        };
        for said in ["Parquet error: Invalid Parquet file. Corrupt footer", "Parquet files are at least 8 bytes long, but file length is 3"] {
            assert_eq!(told(said), ("22P04", "reading x.parquet: not a parquet file, or one that was cut short".to_string()));
        }
        assert_eq!(told("error sending request for url").0, "58030");
    }

    /// Only a web address has a query and a fragment: a file's `?` and `#` are its own marks, and its format and compression are
    /// its ending's (`format_of`, `compression_of`, `glob_at`, `listing_url`).
    #[test]
    fn a_mark_in_a_file_s_name_is_the_file_s_own() -> Result<()> {
        assert!(web("https://h/x.csv?sig=1#a") && web("HTTP://h/x") && !web("http_log#1.csv") && !web("day?.csv"));
        assert_eq!(format_of("day?.csv", &[])?.0, "csv");
        assert_eq!(format_of("https://h/x.csv?sig=1#a", &[])?.0, "csv");
        assert_eq!(format_of("http_log#1.csv", &[])?.0, "csv");
        assert_eq!(compression_of("a#b.csv.gz"), Some("gzip"));
        assert_eq!(glob_at("http_log#1.csv"), None, "a fragment is no glob");
        assert_eq!(glob_at("https://h/x?sig=1"), None, "a query is no glob");
        assert_eq!(glob_at("day?.csv"), Some(3), "a file's `?` is a glob, as it was");
        assert!(listing_url("a[b.csv").is_ok(), "an unclosed `[` is a plain name");
        Ok(())
    }

    /// An address is read whole: `#` and `?` are a file's own marks in any but a web address, where a URL's parser would cut the
    /// name (`file:///d/one#3.csv` was read as, and written over, `/d/one`). A `file://` glob is one, as a path's is.
    #[test]
    fn an_address_keeps_its_files_marks() -> Result<()> {
        let at = |u: &str| -> Result<(String, Option<String>)> { let u = listing_url(u)?; Ok((u.prefix().to_string(), u.get_glob().as_ref().map(|g| g.to_string()))) };
        assert_eq!(at("file:///d/one#3.csv")?, ("d/one#3.csv".to_string(), None));
        assert_eq!(at("s3://b/x#y/a.csv")?, ("x#y/a.csv".to_string(), None));
        assert_eq!(at("s3://b/x#y/p*.csv")?, ("x#y".to_string(), Some("p*.csv".to_string())));
        assert_eq!(at("file:///d/p#*.csv")?, ("d".to_string(), Some("p#*.csv".to_string())));
        assert_eq!(at("https://h/x.csv?sig=1#a")?.0, "x.csv", "a web address has a query and a fragment");
        for (to, place) in [("file:///d/one#3.csv", "d/one#3.csv"), ("s3://b/q?4.csv", "q?4.csv"), ("/d/q[1].csv", "d/q[1].csv"), ("/d/a*b/", "d/a*b"), ("/d/e/../50%25 #*.csv", "d/50%25 #*.csv"), ("/d/plain.csv", "d/plain.csv")] {
            let url = ListingTableUrl::parse(target(to)?)?;
            assert_eq!((url.prefix().as_ref(), url.get_glob(), url.is_collection()), (place, &None, to.ends_with('/')), "{to}");
        }
        assert_eq!(target("https://h/x.csv?sig=1")?, "https://h/x.csv?sig=1");
        assert_eq!(target("/d/50%25#.csv")?, "/d/50%25#.csv", "a path DataFusion reads as it is");
        Ok(())
    }

    /// `d/day=1/a.csv` and `d/day=2/b.csv` in a memory store, registered as `mem://` on a plain session.
    async fn daily() -> (SessionContext, Spec) {
        let ctx = SessionContext::new();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        for (key, text) in [("d/day=1/a.csv", "id,name\n1,ann\n2,bo\n"), ("d/day=2/b.csv", "id,name\n3,cy\n")] {
            store.put(&Path::from(key), PutPayload::from(bytes::Bytes::from(text))).await.unwrap();
        }
        ctx.register_object_store(&url::Url::parse("mem://").unwrap(), store);
        (ctx, Spec { urls: vec!["mem:///d/**/*.csv".to_string()], format: "csv".to_string(), options: BTreeMap::new() })
    }

    /// The rows of a spec's files, planned and read as a query does.
    async fn read_all(ctx: &SessionContext, spec: &Spec) -> Result<Vec<datafusion::arrow::record_batch::RecordBatch>> {
        let (columns, files, settled) = files_table(&ctx.state(), spec, None, &[], None, &outside, |_| None).await?;
        let schema = crate::answer::schema(&columns)?;
        Ok(read(ctx, &files.iter().collect::<Vec<_>>(), &schema, &settled).await?.collect().await?)
    }

    /// A CSV without a header line names its columns `column0`, `column1`, …, padded to the last one's width; with a header, its names
    /// trimmed, a blank one `column<i>`, and a repeat (letters' case aside) `_1`, `_2`, … (the first not taken).
    #[test]
    fn a_csv_s_names_are_the_ones_duckdb_gives_them() {
        let names = |v: &[&str], header: bool| csv_names(v.iter().map(|s| s.to_string()).collect(), header);
        assert_eq!(names(&["a", "b"], false), ["column0", "column1"]);
        assert_eq!(names(&["a", "a", "a", "A"], true), ["a", "a_1", "a_2", "A_3"]);
        assert_eq!(names(&["a", "a", "a_1"], true), ["a", "a_1", "a_1_1"]);
        assert_eq!(names(&["a", "", "c"], true), ["a", "column1", "c"]);
        assert_eq!(names(&[" a ", " b "], true), ["a", "b"], "trimmed");
        assert_eq!(names(&["x"; 12], false)[11], "column11");
        assert_eq!(names(&["x"; 12], false)[0], "column00", "padded to the last one's width");
    }

    /// A column the sample found only blanks (CSV) or nulls (JSON) in is text, so a value after the sample is read, not NULL.
    #[tokio::test]
    async fn what_comes_after_the_sample_is_read() {
        use datafusion::arrow::array::StringArray;
        let ctx = SessionContext::new();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let (mut csv, mut json) = (String::from("id,late\n"), String::new());
        for i in 1..=80_000 {
            let late = i == 3000; // (between the first records and the first of the places that are looked at)
            csv.push_str(&format!("{i},{}\n", if late { "zz" } else { "" }));
            json.push_str(&format!("{{\"id\": {i}, \"late\": {}}}\n", if late { "\"zz\"" } else { "null" }));
        }
        store.put(&Path::from("l/late.csv"), PutPayload::from(bytes::Bytes::from(csv))).await.unwrap();
        store.put(&Path::from("l/late.json"), PutPayload::from(bytes::Bytes::from(json))).await.unwrap();
        ctx.register_object_store(&url::Url::parse("mem://").unwrap(), store);
        for (name, format) in [("late.csv", "csv"), ("late.json", "json")] {
            let spec = Spec { urls: vec![format!("mem:///l/{name}")], format: format.to_string(), options: BTreeMap::new() };
            let mut seen: Vec<String> = vec![];
            for b in read_all(&ctx, &spec).await.unwrap() {
                let late = b.column_by_name("late").unwrap().as_any().downcast_ref::<StringArray>().unwrap();
                seen.extend((0..late.len()).filter(|&i| late.is_valid(i)).map(|i| late.value(i).to_string()));
            }
            assert_eq!(seen, ["zz"], "{name}");
        }
    }

    /// A small file is looked at whole for its columns' types, and a large one at places all over it, its end among them: whole numbers for
    /// thousands of rows, and then numbers with a point. A row that is looked at past the first ones and is broken says nothing.
    #[tokio::test]
    async fn a_column_s_type_is_guessed_from_all_over_a_file() {
        let ctx = SessionContext::new();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        ctx.register_object_store(&url::Url::parse("mem://").unwrap(), store.clone());
        let mut k = 0;
        for (rows, odd) in [(1500, 1499), (1500, 1200), (60_000, 59_999), (60_000, 37_000)] {
            for format in ["csv", "json"] {
                let value = |i: usize| if i >= odd { format!("{i}.5") } else { i.to_string() };
                let text: String = match format {
                    "csv" => std::iter::once("a,b\n".to_string()).chain((0..rows).map(|i| format!("x{i},{}\n", value(i)))).collect(),
                    _ => (0..rows).map(|i| format!("{{\"a\": \"x{i}\", \"b\": {}}}\n", value(i))).collect(),
                };
                k += 1;
                store.put(&Path::from(format!("g/{k}.{format}")), PutPayload::from(bytes::Bytes::from(text))).await.unwrap();
                let spec = Spec { urls: vec![format!("mem:///g/{k}.{format}")], format: format.to_string(), options: BTreeMap::new() };
                let read = read_all(&ctx, &spec).await.unwrap_or_else(|e| panic!("{rows} {odd} {format}: {e:#}"));
                let of = |name: &str| read[0].schema().field_with_name(name).unwrap().data_type().clone();
                assert_eq!((of("a"), of("b")), (DataType::Utf8, DataType::Float64), "{rows} {odd} {format}");
                assert_eq!(read.iter().map(|b| b.num_rows()).sum::<usize>(), rows, "{rows} {odd} {format}");
            }
        }
        // (a place that begins inside a quoted value says nothing of the columns; and where blank lines or comments come before the header, no place takes it for a row)
        let letters: String = std::iter::once("a,b\n".to_string()).chain((0..9000).map(|i| format!("{i},plain\n"))).chain((9000..12_000).map(|i| format!("{i},\"{}\"\n", "Dear Ann, thanks\n".repeat(8)))).collect();
        let below = |top: &str, size: usize| {
            let rows: String = std::iter::once(format!("{top}a,b\n")).chain((0..size / 8).map(|i| format!("{i:07},{i}\n").trim_start_matches('0').to_string())).collect();
            let mut text = rows[..rows[..size].rfind('\n').unwrap() + 1].to_string();
            text += &"\n".repeat(size - text.len());
            text
        };
        let mut files = vec![("letters".to_string(), letters)];
        for size in [131_072, 131_073, 131_500, 133_000] {
            files.extend([(format!("blank{size}"), below("\n\n\n", size)), (format!("comment{size}"), below("# one\n# two\n", size))]);
        }
        for (name, text) in files {
            store.put(&Path::from(format!("g/{name}.csv")), PutPayload::from(bytes::Bytes::from(text))).await.unwrap();
            let options = if name.starts_with("comment") { BTreeMap::from([("comment".to_string(), "#".to_string())]) } else { BTreeMap::new() };
            let spec = Spec { urls: vec![format!("mem:///g/{name}.csv")], format: "csv".to_string(), options };
            let read = read_all(&ctx, &spec).await.unwrap_or_else(|e| panic!("{name}: {e:#}"));
            assert_eq!((read[0].schema().field(0).name().as_str(), read[0].schema().field(0).data_type()), ("a", &DataType::Int64), "{name}");
            assert!(name != "letters" || read.iter().map(|b| b.num_rows()).sum::<usize>() == 12_000);
        }
        // (what is wrong past the first records is the scan's to say, with the line: the guess is those records')
        let text: String = std::iter::once("a,b\n".to_string()).chain((0..1500).map(|i| if i == 1400 { "1,2,3\n".into() } else { format!("{i},{i}\n") })).collect();
        store.put(&Path::from("g/broken.csv"), PutPayload::from(bytes::Bytes::from(text))).await.unwrap();
        let spec = Spec { urls: vec!["mem:///g/broken.csv".to_string()], format: "csv".to_string(), options: BTreeMap::new() };
        let (state, mut found) = (ctx.state(), listed(&ctx.state(), &spec, &outside, &|_: &str| None).await.unwrap());
        let settled = crate::file_shape::settled(&state, &spec, &mut found).await.unwrap();
        let columns = schema_of(&state, &settled, &found).await.unwrap().schema;
        assert!(columns.fields().iter().all(|f| *f.data_type() == DataType::Int64), "{columns:?}");
    }

    /// Each file's own first rows are looked at, however many the file before it has: whole numbers there, a number with a point here.
    #[tokio::test]
    async fn a_file_after_a_long_one_is_looked_at_too() {
        use datafusion::arrow::array::Float64Array;
        let ctx = SessionContext::new();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let csv: String = std::iter::once("n\n".to_string()).chain((0..1500).map(|i| format!("{i}\n"))).collect();
        let json: String = (0..1500).map(|i| format!("{{\"n\": {i}}}\n")).collect();
        for (name, text) in [("1.csv", csv.as_str()), ("2.csv", "n\n0.5\n"), ("1.json", json.as_str()), ("2.json", "{\"n\": 0.5}\n")] {
            store.put(&Path::from(format!("l/{name}")), PutPayload::from(bytes::Bytes::from(text.to_string()))).await.unwrap();
        }
        ctx.register_object_store(&url::Url::parse("mem://").unwrap(), store);
        for format in ["csv", "json"] {
            let spec = Spec { urls: vec![format!("mem:///l/*.{format}")], format: format.to_string(), options: BTreeMap::new() };
            let read = read_all(&ctx, &spec).await.unwrap();
            let sum: f64 = read.iter().flat_map(|b| b.column(0).as_any().downcast_ref::<Float64Array>().unwrap().values().to_vec()).sum();
            assert_eq!(sum, 1_124_250.5, "{format}");
        }
    }

    /// Of many files the first sixteen are looked at and as many of the rest; Arrow files, which say their types, are asked every one.
    #[tokio::test]
    async fn many_files_are_looked_at_from_the_first_to_the_last() {
        use datafusion::arrow::array::{ArrayRef, Float64Array, Int64Array, RecordBatch};
        let ctx = SessionContext::new();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        ctx.register_object_store(&url::Url::parse("mem://").unwrap(), store.clone());
        for i in 0..40 {
            let odd = i == 1 || i == 39;
            let column: ArrayRef = if i == 21 { Arc::new(Float64Array::from(vec![2.5])) } else { Arc::new(Int64Array::from(vec![i])) };
            let batch = RecordBatch::try_from_iter([("n", column)]).unwrap();
            let mut file = datafusion::arrow::ipc::writer::FileWriter::try_new(vec![], &batch.schema()).unwrap();
            file.write(&batch).unwrap();
            let json = if odd { "{\"n\": 0.5, \"z\": 1}\n".to_string() } else { format!("{{\"n\": {i}}}\n") };
            for (format, bytes) in [("csv", format!("n\n{}\n", if odd { "0.5".into() } else { i.to_string() }).into_bytes()), ("json", json.into_bytes()), ("arrow", file.into_inner().unwrap())] {
                store.put(&Path::from(format!("m/{i:02}.{format}")), PutPayload::from(bytes::Bytes::from(bytes))).await.unwrap();
            }
        }
        let whole: f64 = (0..40).sum::<i64>() as f64;
        for (format, want) in [("csv", whole - 40.0 + 1.0), ("json", whole - 40.0 + 1.0), ("arrow", whole - 21.0 + 2.5)] {
            let spec = Spec { urls: vec![format!("mem:///m/*.{format}")], format: format.to_string(), options: BTreeMap::new() };
            let read = read_all(&ctx, &spec).await.unwrap_or_else(|e| panic!("{format}: {e:#}"));
            let sum: f64 = read.iter().flat_map(|b| b.column_by_name("n").unwrap().as_any().downcast_ref::<Float64Array>().unwrap().values().to_vec()).sum();
            assert_eq!(sum, want, "{format}");
            assert!(format != "json" || read[0].schema().field_with_name("z").is_ok(), "{format}");
        }
    }

    /// A JSON key `types` names, which the sample doesn't show (it first comes after the first 1,000 rows), is a column of its
    /// own with that type, and its value is read.
    #[tokio::test]
    async fn a_json_key_named_in_types_is_read_though_the_sample_lacks_it() {
        use datafusion::arrow::array::StringArray;
        let ctx = SessionContext::new();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let json: String = (1..=80_000).map(|i| format!("{{\"id\": {i}{}}}\n", if i == 3000 { ", \"late\": \"zz\"" } else { "" })).collect();
        store.put(&Path::from("l/key.json"), PutPayload::from(bytes::Bytes::from(json))).await.unwrap();
        ctx.register_object_store(&url::Url::parse("mem://").unwrap(), store);
        let spec = Spec { urls: vec!["mem:///l/key.json".to_string()], format: "json".to_string(), options: BTreeMap::new() };
        let types = [("late".to_string(), DataType::Utf8)];
        let (columns, files, settled) = files_table(&ctx.state(), &spec, None, &[], Some(&types[..]), &outside, |_| None).await.unwrap();
        let schema = crate::answer::schema(&columns).unwrap();
        let batches = read(&ctx, &files.iter().collect::<Vec<_>>(), &schema, &settled).await.unwrap().collect().await.unwrap();
        let mut seen: Vec<String> = vec![];
        for b in &batches {
            let late = b.column_by_name("late").unwrap().as_any().downcast_ref::<StringArray>().unwrap();
            seen.extend((0..late.len()).filter(|&i| late.is_valid(i)).map(|i| late.value(i).to_string()));
        }
        assert_eq!(seen, ["zz"]);
    }

    /// A file whose name holds `%`, `#`, `?`, `[` or `*` is read by that name: a listed file's URL is read as the file, not
    /// as a URL decoded again (`as_url`).
    #[tokio::test]
    async fn a_file_is_read_whatever_its_name_holds() {
        let ctx = SessionContext::new();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        for name in ["a%20b.csv", "50%.csv", "é.csv", "a#b.csv", "a?b.csv", "a[1].csv"] {
            store.put(&Path::parse(format!("n/{name}")).unwrap(), PutPayload::from(bytes::Bytes::from("id\n1\n"))).await.unwrap();
        }
        ctx.register_object_store(&url::Url::parse("mem://").unwrap(), store);
        let spec = Spec { urls: vec!["mem:///n/*.csv".to_string()], format: "csv".to_string(), options: BTreeMap::new() };
        let rows: usize = read_all(&ctx, &spec).await.unwrap().iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows, 6);
    }

    /// A glob's `%20` is a space, as the folder's is (`listing_url`): the glob is read as the path is.
    #[tokio::test]
    async fn a_glob_is_decoded_as_its_folder_is() {
        let ctx = SessionContext::new();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        for key in ["g/a b1.csv", "g/ab2.csv"] {
            store.put(&Path::parse(key).unwrap(), PutPayload::from(bytes::Bytes::from("id\n1\n"))).await.unwrap();
        }
        ctx.register_object_store(&url::Url::parse("mem://").unwrap(), store);
        let spec = Spec { urls: vec!["mem:///g/a%20b*.csv".to_string()], format: "csv".to_string(), options: BTreeMap::new() };
        let rows: usize = read_all(&ctx, &spec).await.unwrap().iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows, 1);
    }

    #[tokio::test]
    async fn a_folder_lists_keys_and_reads_as_one_table() {
        let (ctx, spec) = daily().await;
        let state = ctx.state();
        let found = listed(&state, &spec, &outside, |_| None).await.unwrap();
        let full: Vec<String> = found.iter().map(|f| f.full()).collect();
        assert_eq!(full, ["mem:///d/day=1/a.csv", "mem:///d/day=2/b.csv"]);
        let columns = [("id".to_string(), "Int64".to_string()), ("name".to_string(), "Utf8".to_string())];
        assert_eq!(keys(&found, &spec, &[], &columns).unwrap(), [("day".to_string(), "Int64".to_string())]);

        let schema: SchemaRef = Arc::new(Schema::new(vec![Field::new("day", DataType::Int64, true), Field::new("id", DataType::Int64, true), Field::new("name", DataType::Utf8, true)]));
        let files = [("mem:///d/day=1/a.csv", "day=1", WHOLE), ("mem:///d/day=2/b.csv", "day=2", WHOLE)];
        let batches = read_files(&ctx, &files, &schema, &spec).await.unwrap().collect().await.unwrap();
        let mut rows: Vec<(i64, i64)> = vec![];
        for b in &batches {
            let day = b.column_by_name("day").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
            let id = b.column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
            rows.extend((0..b.num_rows()).map(|i| (day.value(i), id.value(i))));
        }
        rows.sort();
        assert_eq!(rows, [(1, 1), (1, 2), (2, 3)]);

        let nope = Spec { urls: vec!["mem:///nope/*.csv".to_string()], ..spec.clone() };
        let err = listed(&state, &nope, &outside, |u| Some(anyhow::anyhow!("no files at {u}"))).await.err();
        assert_eq!(err.map(|e| e.to_string()), Some("no files at mem:///nope/*.csv".to_string()));
    }

    /// A Parquet file's strings are read as the session's Parquet options say, including a `SET` made after the session
    /// is built: views by default, plain once the session says so (`file_format` takes the state's default options).
    #[tokio::test]
    async fn parquet_strings_follow_the_sessions_options() {
        use datafusion::arrow::array::StringArray;
        use datafusion::arrow::record_batch::RecordBatch;
        use datafusion::parquet::arrow::ArrowWriter;
        let ctx = SessionContext::new();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let mut body = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut body, schema.clone(), None).unwrap();
        writer.write(&RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(vec!["a", "b"]))]).unwrap()).unwrap();
        writer.close().unwrap();
        store.put(&Path::from("p/s.parquet"), PutPayload::from(bytes::Bytes::from(body))).await.unwrap();
        ctx.register_object_store(&url::Url::parse("mem://").unwrap(), store);
        let spec = Spec { urls: vec!["mem:///p/*.parquet".to_string()], format: "parquet".to_string(), options: BTreeMap::new() };
        let found = listed(&ctx.state(), &spec, &outside, |_| None).await.unwrap();
        let first = schema_of(&ctx.state(), &spec, &found).await.unwrap().schema;
        assert_eq!(first.field(0).data_type(), &DataType::Utf8View);
        ctx.sql("SET datafusion.execution.parquet.schema_force_view_types = false").await.unwrap().collect().await.unwrap();
        let plain = schema_of(&ctx.state(), &spec, &found).await.unwrap().schema;
        assert_eq!(plain.field(0).data_type(), &DataType::Utf8);
    }

    /// Parquet files that say several types for a column are read as the one that holds them all, the ranges of the files' own types left
    /// out; a number here and a text there is refused by both files' names, and read where the column's type is declared.
    #[tokio::test]
    async fn a_columns_parquet_files_may_say_several_types() {
        use datafusion::arrow::array::{ArrayRef, Float32Array, Int32Array, StringArray};
        use datafusion::arrow::record_batch::RecordBatch;
        use datafusion::parquet::arrow::ArrowWriter;
        let ctx = SessionContext::new();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        ctx.register_object_store(&url::Url::parse("mem://").unwrap(), store.clone());
        let files: [(&str, &str, ArrayRef); 5] = [
            ("p", "1", Arc::new(Int32Array::from(vec![7, -1]))),
            ("p", "2", Arc::new(Int64Array::from(vec![1 << 40]))),
            ("r", "1", Arc::new(Int64Array::from(vec![16_777_217]))),
            ("r", "2", Arc::new(Float32Array::from(vec![0.1]))),
            ("r", "3", Arc::new(StringArray::from(vec!["5"]))),
        ];
        for (folder, name, a) in files {
            let batch = RecordBatch::try_from_iter([("k", Arc::new(Int64Array::from(vec![1; a.len()])) as ArrayRef), ("a", a)]).unwrap();
            let mut body = Vec::new();
            let mut writer = ArrowWriter::try_new(&mut body, batch.schema(), None).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
            store.put(&Path::from(format!("{folder}/{name}.parquet")), PutPayload::from(bytes::Bytes::from(body))).await.unwrap();
        }
        let read = |glob: &str, declared: Option<Vec<FieldRef>>| {
            let (ctx, spec) = (ctx.clone(), Spec { urls: vec![format!("mem:///{glob}.parquet")], format: "parquet".to_string(), options: BTreeMap::new() });
            async move {
                let (columns, files, spec) = files_table(&ctx.state(), &spec, declared, &[], None, &outside, |_| None).await?;
                assert!(files.iter().all(|f| f.stats.contains_key("k") && !f.stats.contains_key("a")), "a range of another type than the column's: {:?}", files[0].stats);
                let schema = crate::answer::schema(&columns)?;
                let rows = read(&ctx, &files.iter().collect::<Vec<_>>(), &schema, &spec).await?.select_columns(&["a"])?.collect().await?;
                let mut rows = rows_text(&rows);
                rows.sort();
                anyhow::Ok((columns[1].1.clone(), rows))
            }
        };
        assert_eq!(read("p/*", None).await.unwrap(), ("Int64".to_string(), vec!["-1".to_string(), (1i64 << 40).to_string(), "7".to_string()]));
        assert_eq!(read("r/[12]", None).await.unwrap(), ("Float64".to_string(), vec!["0.10000000149011612".to_string(), "16777217.0".to_string()]));
        let e = read("r/[13]", None).await.unwrap_err();
        assert!(e.to_string().starts_with("a is bigint in 1.parquet and text in 3.parquet: no type holds both"), "{e}");
        let declared = vec![Arc::new(Field::new("k", DataType::Int64, true)), Arc::new(Field::new("a", DataType::Utf8, true))];
        assert_eq!(read("r/*", Some(declared)).await.unwrap().1.len(), 3);
    }

    /// A Parquet file outside the lake (no page index, as DuckDB and pyarrow write one) is read by the footer its
    /// planning cached: each query lists it and reads it, and the footer is cached as of its listing's time, found
    /// again by each read. (Opened as of another time, every query's planning and every range's open parsed it again.)
    #[tokio::test]
    async fn a_files_footer_is_parsed_once_for_its_queries() {
        use datafusion::arrow::array::Int64Array;
        use datafusion::arrow::record_batch::RecordBatch;
        use datafusion::parquet::arrow::ArrowWriter;
        use datafusion::parquet::file::properties::{EnabledStatistics, WriterProperties};
        let ctx = SessionContext::new();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        let props = WriterProperties::builder().set_statistics_enabled(EnabledStatistics::Chunk).set_offset_index_disabled(true).set_max_row_group_row_count(Some(100)).build();
        let mut body = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut body, schema.clone(), Some(props)).unwrap();
        writer.write(&RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from_iter_values(0..1000))]).unwrap()).unwrap();
        writer.close().unwrap();
        store.put(&Path::from("p/n.parquet"), PutPayload::from(bytes::Bytes::from(body))).await.unwrap();
        let listed_at = store.head(&Path::from("p/n.parquet")).await.unwrap().last_modified;
        ctx.register_object_store(&url::Url::parse("mem://").unwrap(), store);
        let spec = Spec { urls: vec!["mem:///p/*.parquet".to_string()], format: "parquet".to_string(), options: BTreeMap::new() };
        for _ in 0..2 {
            let (_, files, _) = files_table(&ctx.state(), &spec, None, &[], None, &outside, |_| None).await.unwrap(); // (a query's planning)
            assert_eq!(files[0].modified, listed_at.timestamp_nanos_opt());
            let found = listed(&ctx.state(), &spec, &outside, |_| None).await.unwrap();
            let schema = schema_of(&ctx.state(), &spec, &found).await.unwrap().schema;
            let rows: usize = read(&ctx, &files.iter().collect::<Vec<_>>(), &schema, &spec).await.unwrap().collect().await.unwrap().iter().map(|b| b.num_rows()).sum();
            assert_eq!(rows, 1000);
        }
        let cached = ctx.runtime_env().cache_manager.get_file_metadata_cache().list_entries();
        let entry = &cached[&Path::from("p/n.parquet")];
        assert_eq!(entry.value.meta.last_modified, listed_at, "the footer is cached as of its listing, not of another time");
        assert!(entry.hits >= 1, "the last query's read found the footer its planning cached");
    }

    /// An Arrow IPC file as arrow-rs writes it (64-byte padding after its magic) and a stream, from a store that
    /// answers with a stream as a bucket does, are read as one table: the file's schema from its footer.
    #[tokio::test]
    async fn arrow_files_and_streams_from_a_store_are_one_table() {
        use datafusion::arrow::ipc::writer::{FileWriter, StreamWriter};
        use datafusion::arrow::record_batch::RecordBatch;
        let ctx = SessionContext::new();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        for (i, file) in [(0i64, true), (1, false)] {
            let note = [("a".to_string(), i.to_string())];
            let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]).with_metadata(note.into()));
            let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![i]))]).unwrap();
            let mut body = Vec::new();
            if file {
                let mut w = FileWriter::try_new(&mut body, &schema).unwrap();
                w.write(&batch).unwrap();
                w.finish().unwrap();
            } else {
                let mut w = StreamWriter::try_new(&mut body, &schema).unwrap();
                w.write(&batch).unwrap();
                w.finish().unwrap();
            }
            store.put(&Path::from(format!("p/{i}.arrow")), PutPayload::from(bytes::Bytes::from(body))).await.unwrap();
        }
        ctx.register_object_store(&url::Url::parse("mem://").unwrap(), store);
        let spec = Spec { urls: vec!["mem:///p/*.arrow".to_string()], format: "arrow".to_string(), options: BTreeMap::new() };
        let found = listed(&ctx.state(), &spec, &outside, |_| None).await.unwrap();
        let schema = schema_of(&ctx.state(), &spec, &found).await.unwrap().schema;
        assert_eq!((schema.fields().len(), schema.field(0).data_type()), (1, &DataType::Int64));
        assert!(schema.metadata().is_empty());
    }

    /// A CSV's header is read once: its names are still known with the file gone, and a file changed since is read again.
    #[tokio::test]
    async fn a_header_is_kept_until_its_file_changes() {
        let (ctx, store) = (SessionContext::new(), Arc::new(InMemory::new()));
        let names = ["h/1.csv", "h/2.csv"].map(Path::from);
        for (at, text) in names.iter().zip(["id,x\n1,2\n", "x,id\n2,1\n"]) {
            store.put(at, PutPayload::from(text.as_bytes().to_vec())).await.unwrap();
        }
        ctx.register_object_store(&url::Url::parse("mem://").unwrap(), store.clone());
        let mut spec = Spec { urls: vec!["mem:///h/*.csv".to_string()], format: "csv".to_string(), options: BTreeMap::new() };
        let mut found = listed(&ctx.state(), &spec, &outside, |_| None).await.unwrap();
        let first = headers(&ctx.state(), &spec, &found).await.unwrap();
        assert_eq!(first, [["id", "x"], ["x", "id"]]);
        for at in &names {
            store.delete(at).await.unwrap();
        }
        assert_eq!(headers(&ctx.state(), &spec, &found).await.unwrap(), first);
        spec.options.insert("delim".into(), ";".into());
        assert!(headers(&ctx.state(), &spec, &found).await.is_err(), "other options, other names");
        spec.options.clear();
        found[1].object.last_modified += chrono::Duration::seconds(1);
        assert!(headers(&ctx.state(), &spec, &found).await.is_err(), "a changed file");
    }

    /// Arrow files of one folder with their columns in another order are read by name, as CSV's are: `(1, 2)` and `(10, 20)`.
    #[tokio::test]
    async fn arrow_files_with_their_columns_in_another_order() {
        use datafusion::arrow::ipc::writer::FileWriter;
        use datafusion::arrow::record_batch::RecordBatch;
        let ctx = SessionContext::new();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        for (i, (names, values)) in [(vec!["id", "x"], vec![1i64, 2]), (vec!["x", "id"], vec![20, 10])].into_iter().enumerate() {
            let schema = Arc::new(Schema::new(names.iter().map(|n| Field::new(*n, DataType::Int64, false)).collect::<Vec<_>>()));
            let columns: Vec<Arc<dyn Array>> = values.iter().map(|v| Arc::new(Int64Array::from(vec![*v])) as Arc<dyn Array>).collect();
            let batch = RecordBatch::try_new(schema.clone(), columns).unwrap();
            let mut body = Vec::new();
            let mut w = FileWriter::try_new(&mut body, &schema).unwrap();
            w.write(&batch).unwrap();
            w.finish().unwrap();
            store.put(&Path::from(format!("p/{i}.arrow")), PutPayload::from(bytes::Bytes::from(body))).await.unwrap();
        }
        ctx.register_object_store(&url::Url::parse("mem://").unwrap(), store);
        let spec = Spec { urls: vec!["mem:///p/*.arrow".to_string()], format: "arrow".to_string(), options: BTreeMap::new() };
        let mut rows: Vec<(i64, i64)> = vec![];
        for b in read_all(&ctx, &spec).await.unwrap() {
            let id = b.column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
            let x = b.column_by_name("x").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
            rows.extend((0..b.num_rows()).map(|i| (id.value(i), x.value(i))));
        }
        rows.sort();
        assert_eq!(rows, [(1, 2), (10, 20)]);
    }

    /// A CSV column the sample read as DATEs holds a time of day further down: refused by name (22007, with the `types` that
    /// would read it as a time), never cut to its day. At midnight, or empty, the value is a DATE as the rest are.
    #[tokio::test]
    async fn a_time_in_a_column_of_dates_is_refused_not_cut() {
        let ctx = SessionContext::new();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let file = |last: &str| {
            let mut s = String::from("id,day\n");
            // (between the first records and the first of the places that are looked at)
            (1..=80_000).for_each(|i| s.push_str(&format!("{i},{}\n", if i == 3000 { last } else { "2024-05-01" })));
            s
        };
        for (name, last) in [("time", "2024-05-02 10:00:00"), ("midnight", "2024-05-02 00:00:00"), ("empty", "")] {
            store.put(&Path::from(format!("d/{name}.csv")), PutPayload::from(bytes::Bytes::from(file(last)))).await.unwrap();
        }
        ctx.register_object_store(&url::Url::parse("mem://").unwrap(), store);
        let spec = |name: &str| Spec { urls: vec![format!("mem:///d/{name}.csv")], format: "csv".to_string(), options: BTreeMap::new() };
        let err = read_all(&ctx, &spec("time")).await.unwrap_err();
        assert_eq!(crate::codes::of(&err), "22007");
        assert!(format!("{err:#}").contains("types => {'day': 'TIMESTAMP'}"), "{err:#}");
        for name in ["midnight", "empty"] {
            let batches = read_all(&ctx, &spec(name)).await.unwrap();
            assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 80_000, "{name}");
            assert!(batches.iter().all(|b| *b.column_by_name("day").unwrap().data_type() == DataType::Date32), "{name}");
        }
    }

    /// The table factor of `FROM <sql>`, as the expander takes it.
    fn table_of(sql: &str) -> TableFactor {
        use datafusion::sql::sqlparser::{ast::{SetExpr, Statement}, dialect::GenericDialect, parser::Parser};
        let Ok(mut stmts) = Parser::parse_sql(&GenericDialect {}, &format!("SELECT * FROM {sql}")) else { panic!("{sql}") };
        let Statement::Query(q) = stmts.remove(0) else { panic!("a query") };
        let SetExpr::Select(s) = *q.body else { panic!("a select") };
        s.from.into_iter().next().expect("a table").relation
    }

    /// `types` is a struct of the columns and their types, kept in the spec as `"name" TYPE, …`. The list form, a string,
    /// `types` with `columns` or with `all_varchar => true`, and `types` on a format but CSV are refused.
    #[test]
    fn types_is_a_struct_of_the_columns_and_their_types() {
        let name = table(&table_of("read_csv('a.csv', types => {'zip': 'VARCHAR', 'n': 'INT'})"), &[]).unwrap().unwrap();
        assert_eq!(spec(&name).unwrap().options["types"], "\"zip\" VARCHAR, \"n\" INT");
        assert!(table(&table_of("read_csv('a.csv', types => {'zip': 'VARCHAR'}, all_varchar => false)"), &[]).is_ok());
        for sql in ["read_csv('a.csv', types => ['VARCHAR', 'INT'])", "read_csv('a.csv', types => 'zip VARCHAR')"] {
            assert!(table(&table_of(sql), &[]).unwrap_err().to_string().contains("struct"), "{sql}");
        }
        let with_columns = table(&table_of("read_csv('a.csv', types => {'zip': 'VARCHAR'}, columns => {'zip': 'VARCHAR'})"), &[]).unwrap_err();
        assert!(with_columns.to_string().contains("columns"), "{with_columns}");
        let all_text = table(&table_of("read_csv('a.csv', types => {'zip': 'VARCHAR'}, all_varchar => true)"), &[]).unwrap_err();
        assert!(all_text.to_string().contains("all_varchar"), "{all_text}");
        assert!(table(&table_of("read_parquet('a.parquet', types => {'zip': 'VARCHAR'})"), &[]).is_err());
    }

    /// `retyped` replaces the named columns' types and keeps the others; a name the files don't have is refused, naming
    /// it and the columns they have.
    #[test]
    fn types_replace_the_named_columns_and_refuse_a_name_the_files_lack() {
        let schema: SchemaRef = Arc::new(Schema::new(vec![Field::new("zip", DataType::Int64, true), Field::new("n", DataType::Int64, true)]));
        let typed = retyped(&schema, &[("zip".to_string(), DataType::Utf8)], false).unwrap();
        let kinds: Vec<(&str, DataType)> = typed.fields().iter().map(|f| (f.name().as_str(), f.data_type().clone())).collect();
        assert_eq!(kinds, [("zip", DataType::Utf8), ("n", DataType::Int64)]);
        assert_eq!(schema.field(0).data_type(), &DataType::Int64, "the schema it was given is as it was");
        let err = retyped(&schema, &[("nope".to_string(), DataType::Utf8)], false).unwrap_err();
        assert_eq!(err.to_string(), "types names nope, which the files don't have: their columns are zip, n");
        let later = retyped(&schema, &[("nope".to_string(), DataType::Utf8)], true).unwrap();
        assert_eq!(later.fields().iter().map(|f| f.name().as_str()).collect::<Vec<_>>(), ["zip", "n", "nope"]);
    }

    /// A CSV read with its text column as text and its integer column as an integer keeps `007`, and a value the integer
    /// won't take is refused in Postgres's words, with its file and its column (`file_refusals`).
    #[tokio::test]
    async fn csv_columns_are_read_as_the_types_given() {
        use datafusion::arrow::array::StringArray;
        let ctx = SessionContext::new();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        store.put(&Path::from("c/a.csv"), PutPayload::from(bytes::Bytes::from("zip,n\n007,1\n"))).await.unwrap();
        store.put(&Path::from("c/b.csv"), PutPayload::from(bytes::Bytes::from("zip,n\n02134,2.5\n"))).await.unwrap();
        ctx.register_object_store(&url::Url::parse("mem://").unwrap(), store);
        let spec = Spec { urls: vec!["mem:///c/a.csv".to_string()], format: "csv".to_string(), options: BTreeMap::new() };
        let schema: SchemaRef = Arc::new(Schema::new(vec![Field::new("zip", DataType::Utf8, true), Field::new("n", DataType::Int32, true)]));
        let batches = read_files(&ctx, &[("mem:///c/a.csv", "", WHOLE)], &schema, &spec).await.unwrap().collect().await.unwrap();
        let zip = batches[0].column_by_name("zip").unwrap().as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(zip.value(0), "007");
        let err = read_files(&ctx, &[("mem:///c/b.csv", "", WHOLE)], &schema, &spec).await.unwrap().collect().await.unwrap_err();
        assert_eq!(crate::codes::words(&anyhow::Error::from(err)), r#"invalid input syntax for type integer: "2.5" (b.csv, column n, whose type is guessed from the first rows: name it, read_csv(…, types => {'n': 'DOUBLE'}))"#);
    }

    /// A CSV column whose sampled times name their zone is a TIMESTAMPTZ and holds their instants; one whose times name none is
    /// a TIMESTAMP, as before; one of both is text. A NULL says nothing, and neither does a column of anything else.
    #[tokio::test]
    async fn a_csv_column_of_times_that_name_their_zone_is_a_timestamptz() {
        use datafusion::arrow::array::AsArray;
        use datafusion::arrow::datatypes::{TimeUnit, TimestampSecondType};
        let ctx = SessionContext::new();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        for (key, text) in [
            ("z/a.csv", "at,local,both,note\n2024-03-01T00:00:00Z,2024-03-01T00:00:00,2024-03-01T00:00:00Z,x Z\n,,2024-03-01,\n2024-03-01 00:00:00+02,2024-03-01,,y+02\n"),
            ("m/a.csv", "at\n2024-03-01T00:00:00Z\n"),
            ("m/b.csv", "at\n2024-03-01T00:00:00\n"),
            ("f/a.csv", "at\n2024-03-01 00:00:00.5 America/New_York\n"),
        ] {
            store.put(&Path::from(key), PutPayload::from(bytes::Bytes::from(text))).await.unwrap();
        }
        ctx.register_object_store(&url::Url::parse("mem://").unwrap(), store);
        let state = ctx.state();
        let of = |at: &str| Spec { urls: vec![format!("mem:///{at}/*.csv")], format: "csv".to_string(), options: BTreeMap::new() };
        let types = async |at: &str| {
            let found = listed(&state, &of(at), &outside, |_| None).await.unwrap();
            schema_of(&state, &of(at), &found).await.unwrap().schema
        };
        let zoned = |unit| DataType::Timestamp(unit, Some("+00:00".into()));
        let schema = types("z").await;
        let got: Vec<DataType> = schema.fields().iter().map(|f| f.data_type().clone()).collect();
        assert_eq!(got, [zoned(TimeUnit::Second), DataType::Timestamp(TimeUnit::Second, None), DataType::Utf8, DataType::Utf8]);
        assert_eq!(types("m").await.field(0).data_type(), &DataType::Utf8, "one file's times name a zone, the other's don't");
        assert_eq!(types("f").await.field(0).data_type(), &zoned(TimeUnit::Millisecond));

        let rows = read_files(&ctx, &[("mem:///z/a.csv", "", &[][..])], &schema, &of("z")).await.unwrap().collect().await.unwrap();
        let at = rows[0].column(0).as_primitive::<TimestampSecondType>();
        assert_eq!(at.iter().collect::<Vec<_>>(), [Some(1_709_251_200), None, Some(1_709_244_000)]);
    }

    /// A CSV's column declared a TIMESTAMP or a DATE keeps the time its texts write, whatever zone they name, as Postgres's cast
    /// of such a text does (`2024-03-01 00:00:00+02` was 22:00 the day before); a text that names none reads as before.
    #[tokio::test]
    async fn a_csv_column_declared_a_timestamp_keeps_the_time_written() {
        use datafusion::arrow::array::AsArray;
        use datafusion::arrow::datatypes::{Date32Type, TimeUnit, TimestampMicrosecondType};
        let ctx = SessionContext::new();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let text = "at,day\n2024-03-01T00:00:00+02,2024-03-01 00:00:00+02\n,\n2024-03-01 00:00:00.5 America/New_York,2024-03-01T23:30:00-05:00\n2024-03-01 00:00:00,2024-03-01\n";
        store.put(&Path::from("w/a.csv"), PutPayload::from(bytes::Bytes::from(text))).await.unwrap();
        ctx.register_object_store(&url::Url::parse("mem://").unwrap(), store);
        let schema: SchemaRef = Arc::new(Schema::new(vec![Field::new("at", DataType::Timestamp(TimeUnit::Microsecond, None), true), Field::new("day", DataType::Date32, true)]));
        for option in ["columns", "types"] {
            let options = BTreeMap::from([(option.to_string(), "\"at\" TIMESTAMP, \"day\" DATE".to_string())]);
            let spec = Spec { urls: vec!["mem:///w/a.csv".to_string()], format: "csv".to_string(), options };
            let rows = read_files(&ctx, &[("mem:///w/a.csv", "", &[][..])], &schema, &spec).await.unwrap().collect().await.unwrap();
            let rows = datafusion::arrow::compute::concat_batches(&rows[0].schema(), &rows).unwrap();
            let (at, day) = (rows.column(0).as_primitive::<TimestampMicrosecondType>(), rows.column(1).as_primitive::<Date32Type>());
            const MIDNIGHT: i64 = 1_709_251_200_000_000; // (2024-03-01 00:00:00)
            assert_eq!(at.iter().collect::<Vec<_>>(), [Some(MIDNIGHT), None, Some(MIDNIGHT + 500_000), Some(MIDNIGHT)], "{option}");
            assert_eq!(day.iter().collect::<Vec<_>>(), [Some(19_783), None, Some(19_783), Some(19_783)], "{option}");
        }
    }

    /// A name's compression ending is read as the format before it, with the compression as an option: `x.csv.gz` is gzip-ed
    /// CSV, and `.tsv` keeps its tab. Parquet and Arrow with an ending are refused, and a name with no format says so.
    #[test]
    fn compressed_names_are_their_format_compressed() {
        let with = |pairs: &[(&str, &str)]| pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect::<BTreeMap<String, String>>();
        assert_eq!(format_of("s3://b/x.csv.gz", &[]).unwrap(), ("csv".to_string(), with(&[("compression", "gzip")])));
        assert_eq!(format_of("https://h/x.CSV.ZST?v=1", &[]).unwrap(), ("csv".to_string(), with(&[("compression", "zstd")])));
        assert_eq!(format_of("x.csv.bz2", &[]).unwrap().1["compression"], "bzip2");
        assert_eq!(format_of("x.csv.xz", &[]).unwrap().1["compression"], "xz");
        assert_eq!(format_of("dir/x.tsv.gz", &[]).unwrap(), ("csv".to_string(), with(&[("compression", "gzip"), ("delim", "\t")])));
        assert_eq!(format_of("x.jsonl.zst", &[]).unwrap(), ("json".to_string(), with(&[("compression", "zstd")])));
        assert_eq!(format_of("x.ndjson.bz2", &[]).unwrap(), ("json".to_string(), with(&[("compression", "bzip2")])));
        assert_eq!(format_of("x.csv", &[]).unwrap(), ("csv".to_string(), BTreeMap::new()));
        assert_eq!(compression_of("x.parquet"), None);
        for name in ["x.parquet.gz", "x.arrow.zst"] {
            assert!(format_of(name, &[]).unwrap_err().to_string().contains("compressed inside the file"), "{name}");
        }
        assert!(format_of("x.gz", &[]).unwrap_err().to_string().contains("which format?"));
        assert_eq!(name_options("json", "x.txt").unwrap(), BTreeMap::new());
        assert_eq!(name_options("delta", "x.gz").unwrap(), BTreeMap::new(), "a table's folder isn't a file");
    }

    /// A compression as an option says it, in any of DataFusion's spellings; anything else is refused by its name.
    #[test]
    fn compression_options_take_their_names() {
        assert_eq!(compression_named("gz").unwrap(), CompressionTypeVariant::GZIP);
        assert_eq!(compression_named("ZSTD").unwrap(), CompressionTypeVariant::ZSTD);
        assert_eq!(compression_named("bz2").unwrap(), CompressionTypeVariant::BZIP2);
        assert_eq!(compression_named("xz").unwrap(), CompressionTypeVariant::XZ);
        assert_eq!(compression_named("uncompressed").unwrap(), CompressionTypeVariant::UNCOMPRESSED);
        assert!(compression_named("lz4").unwrap_err().to_string().starts_with("compression lz4: gzip, zstd, bzip2 or xz"));
    }

    /// The reading functions take a name's compression, or the call's own, and refuse a list whose names disagree and a
    /// compressed Parquet or Arrow name.
    #[test]
    fn read_calls_take_the_names_compression() {
        let read = |sql: &str| spec(&table(&table_of(sql), &[]).unwrap().unwrap()).unwrap();
        assert_eq!(read("read_csv('a.csv.gz')").options["compression"], "gzip");
        assert_eq!(read("read_csv('a.csv.gz', compression => 'zstd')").options["compression"], "zstd");
        assert_eq!(read("read_json('a.jsonl.zst')").options["compression"], "zstd");
        assert_eq!(read("read_json('a.jsonl', compression => 'xz')").options["compression"], "xz");
        assert_eq!(read("read_csv(['a.csv.gz', 'b.csv.gz'])").options["compression"], "gzip");
        assert!(read("read_csv('a.csv')").options.get("compression").is_none());
        let mixed = table(&table_of("read_csv(['a.csv', 'b.csv.gz'])"), &[]).unwrap_err();
        assert!(mixed.to_string().contains("compressed differently"), "{mixed}");
        let parquet = table(&table_of("read_parquet('a.parquet.gz')"), &[]).unwrap_err();
        assert!(parquet.to_string().contains("compressed inside the file"), "{parquet}");
        let option = table(&table_of("read_parquet('a.parquet', compression => 'gzip')"), &[]).unwrap_err();
        assert!(option.to_string().contains("no option compression"), "{option}");
    }

    /// `text`, as a JSON file `key` of a memory store, read as a query reads it, with the spec's `options` and `types`.
    async fn read_json_text(key: &str, text: Vec<u8>, options: &[(&str, &str)], types: Option<&[(String, DataType)]>) -> Result<Vec<datafusion::arrow::record_batch::RecordBatch>> {
        let ctx = SessionContext::new();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        store.put(&Path::from(key), PutPayload::from(bytes::Bytes::from(text))).await.unwrap();
        ctx.register_object_store(&url::Url::parse("mem://").unwrap(), store);
        let options = options.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        let spec = Spec { urls: vec![format!("mem:///{key}")], format: "json".to_string(), options };
        let (columns, files, settled) = files_table(&ctx.state(), &spec, None, &[], types, &outside, |_| None).await?;
        let schema = crate::answer::schema(&columns)?;
        Ok(read(&ctx, &files.iter().collect::<Vec<_>>(), &schema, &settled).await?.collect().await?)
    }

    /// Each row of a read as its columns' texts joined by `|` (`NULL` for a null), whatever the columns' types.
    fn rows_text(batches: &[datafusion::arrow::record_batch::RecordBatch]) -> Vec<String> {
        use datafusion::arrow::util::display::array_value_to_string;
        let mut rows = vec![];
        for b in batches {
            for i in 0..b.num_rows() {
                let cells: Vec<String> = b.columns().iter().map(|c| if c.is_null(i) { "NULL".to_string() } else { array_value_to_string(c, i).unwrap() }).collect();
                rows.push(cells.join("|"));
            }
        }
        rows
    }

    /// A list of objects, and objects over several lines, read as the same rows as objects a line do: a text with brackets, quotes
    /// and a null in it reads as it did.
    #[tokio::test]
    async fn a_list_and_objects_over_lines_read_as_objects_a_line_do() {
        let lines = "{\"id\": 1, \"s\": \"[x, {y}]\"}\n{\"id\": 2, \"s\": \"q\\\"}\"}\n{\"id\": 3, \"s\": null}\n";
        let list = "[{\"id\": 1, \"s\": \"[x, {y}]\"},\n {\"id\": 2, \"s\": \"q\\\"}\"},\n {\"id\": 3, \"s\": null}]";
        let over = "{\n \"id\": 1,\n \"s\": \"[x, {y}]\"\n}\n{\n \"id\": 2, \"s\": \"q\\\"}\"\n}\n{\"id\": 3, \"s\": null}";
        let want = ["1|[x, {y}]", "2|q\"}", "3|NULL"];
        let one_a_line = read_json_text("l/lines.json", lines.as_bytes().to_vec(), &[], None).await.unwrap();
        assert_eq!(rows_text(&one_a_line), want);
        for (text, said) in [(list, "array"), (over, "unstructured")] {
            for options in [&[("format", said)][..], &[("format", "auto")], &[]] {
                let read = read_json_text("l/x.json", text.as_bytes().to_vec(), options, None).await.unwrap();
                assert_eq!(rows_text(&read), want, "{said} {options:?}"); // (said, or found from the file)
            }
        }
    }

    /// A gzip-ed list is read as its rows: its compression is the spec's, and the list is read after it is decompressed.
    #[tokio::test]
    async fn a_gzip_list_reads_its_rows() {
        use std::io::Write;
        let mut gz = flate2::write::GzEncoder::new(vec![], flate2::Compression::default());
        gz.write_all(b"[{\"id\": 1, \"s\": \"a\"}, {\"id\": 2, \"s\": \"b\"}]").unwrap();
        let body = gz.finish().unwrap();
        let batches = read_json_text("l/list.json.gz", body, &[("format", "array"), ("compression", "gzip")], None).await.unwrap();
        assert_eq!(rows_text(&batches), ["1|a", "2|b"]);
    }

    /// A list's numbers of many digits are exact when the column is declared a DECIMAL, as a file of objects a line gives them.
    #[tokio::test]
    async fn a_list_s_long_numbers_are_exact_as_a_declared_decimal() {
        let text = b"[{\"n\": 12345678901234567890123}, {\"n\": -7}]".to_vec();
        let types = [("n".to_string(), DataType::Decimal128(30, 0))];
        let batches = read_json_text("l/digits.json", text, &[("format", "array")], Some(&types[..])).await.unwrap();
        assert_eq!(rows_text(&batches), ["12345678901234567890123", "-7"]);
    }

    /// A list over 10 MB, which DataFusion would cut into ranges of its bytes, is read once and whole: each object is one row.
    #[tokio::test]
    async fn a_list_over_10_mb_is_read_once_and_whole() {
        let pad = "x".repeat(100);
        let mut text = String::from("[");
        for i in 0..110_000 {
            if i > 0 {
                text.push(',');
            }
            text.push_str(&format!("{{\"id\": {i}, \"s\": \"{pad}\"}}"));
        }
        text.push(']');
        assert!(text.len() > 10 << 20, "the list is over 10 MB: {}", text.len());
        let batches = read_json_text("l/big.json", text.into_bytes(), &[("format", "array")], None).await.unwrap();
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 110_000);
    }

    /// A key that comes after the sample (its first 1,000 objects) is refused by name, as it is for objects a line.
    #[tokio::test]
    async fn a_list_s_key_the_sample_lacked_is_refused_by_name() {
        let mut text = String::from("[");
        for i in 1..=15_000 {
            text.push_str(&format!("{{\"id\": {i}}}, "));
        }
        text.push_str("{\"id\": 1500, \"late\": \"zz\"}]");
        let err = read_json_text("l/late.json", text.into_bytes(), &[("format", "array")], None).await.err().expect("a key no column has is refused");
        assert!(err.to_string().contains("late: a key the first rows don't have"), "{err}");
    }

    /// `format` is a read_json option, and its values are the forms it names; another value is refused as `new_line`'s is.
    #[tokio::test]
    async fn read_json_takes_a_format_that_names_its_form() {
        let read = |sql: &str| spec(&table(&table_of(sql), &[]).unwrap().unwrap()).unwrap();
        assert_eq!(read("read_json('a.json', format => 'array')").options["format"], "array");
        assert!(table(&table_of("read_csv('a.csv', format => 'array')"), &[]).is_err(), "CSV has no format option");
        let ctx = SessionContext::new();
        let state = ctx.state();
        let spec_of = |format: &str| Spec { urls: vec!["mem:///x.json".into()], format: "json".into(), options: BTreeMap::from([("format".to_string(), format.to_string())]) };
        assert!(file_format(&spec_of("array"), &state).is_ok());
        let err = file_format(&spec_of("arrow"), &state).err().expect("refused");
        assert!(err.to_string().contains("format is auto, newline_delimited, array or unstructured, not \"arrow\""), "{err}");
    }

    /// A folder of gzip-ed CSV files is listed by its `.csv.gz` files (not its plain `.csv` ones) and read as a table of CSV.
    #[tokio::test]
    async fn a_folder_of_gzip_csv_reads_as_csv() {
        use std::io::Write;
        let ctx = SessionContext::new();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let mut gz = flate2::write::GzEncoder::new(vec![], flate2::Compression::default());
        gz.write_all(b"id,name\n1,ann\n2,bo\n").unwrap();
        let body = gz.finish().unwrap();
        for key in ["g/a.csv.gz", "g/plain.csv"] {
            store.put(&Path::from(key), PutPayload::from(bytes::Bytes::from(body.clone()))).await.unwrap();
        }
        ctx.register_object_store(&url::Url::parse("mem://").unwrap(), store);
        let spec = Spec { urls: vec!["mem:///g/".to_string()], format: "csv".to_string(), options: BTreeMap::from([("compression".to_string(), "gzip".to_string())]) };
        let state = ctx.state();
        let found = listed(&state, &spec, &outside, |_| None).await.unwrap();
        assert_eq!(found.iter().map(|f| f.full()).collect::<Vec<_>>(), ["mem:///g/a.csv.gz"]);
        let schema = schema_of(&state, &spec, &found).await.unwrap().schema;
        assert_eq!(schema.fields().iter().map(|f| f.name().as_str()).collect::<Vec<_>>(), ["id", "name"]);
        let batches = read_files(&ctx, &[("mem:///g/a.csv.gz", "", WHOLE)], &schema, &spec).await.unwrap().collect().await.unwrap();
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 2);
    }

    /// A blob URL's stand-in round-trips through DataFusion and back: `stand_in` → `ListingTableUrl::parse` → the store's path →
    /// `Found::full` → parse again, unchanged, and `blob_of` gives the URL back. Chromium's opaque form, Node's, and an IPv6
    /// origin (whose `[` no glob may read) all pass; a stand-in names no glob.
    #[test]
    fn a_blob_url_round_trips_through_its_stand_in() {
        for blob in ["blob:https://o/6f1c0e2a-uuid", "blob:nodedata:6f1c0e2a-uuid", "blob:https://[::1]:8080/u"] {
            let name = stand_in(blob);
            assert!(glob_at(&name).is_none() && glob_at(blob).is_none(), "{blob}");
            assert_eq!(scheme(blob), Some("blob"));
            assert_eq!(blob_of(&name).as_deref(), Some(blob));
            let url = listing_url(blob).unwrap();
            assert_eq!(url.object_store().as_str(), "blob:///", "the store URL; the registry key it is read through is blob://");
            let object = ObjectMeta { location: Path::from(url.prefix().as_ref()), last_modified: chrono::DateTime::UNIX_EPOCH, size: 4, e_tag: None, version: None };
            let found = Found { store: Arc::new(InMemory::new()), url, object, asked: 0 };
            let full = found.full();
            assert_eq!(full, name, "{blob}");
            assert_eq!(blob_of(&full).as_deref(), Some(blob));
            let again = ListingTableUrl::parse(&full).unwrap();
            assert_eq!(again.as_str(), ListingTableUrl::parse(&name).unwrap().as_str());
            assert_eq!(again.prefix().as_ref(), found.object.location.as_ref(), "the file is its stand-in's path");
        }
        assert_eq!(blob_of("blob:///not-base64!"), None);
        assert_eq!(blob_of("https://o/u"), None);
    }

    /// A blob URL is one file, never a path or a lake's name: `lake_files::relative` leaves it be, and a bare `'blob:…'` (no
    /// reader) is refused by name, with the readers' names. Read by a reader, it is the file's spec, its URL as written.
    #[test]
    fn a_blob_url_is_read_by_a_reader_and_never_as_a_path() {
        let blob = "blob:https://o/6f1c0e2a-uuid";
        assert!(crate::lake_files::relative("mem:///", blob).is_none(), "not the lake's file");
        let bare = format_of(blob, &[]).unwrap_err();
        assert!(bare.to_string().contains("read_csv"), "{bare}");
        assert_eq!(crate::codes::of(&bare), "22023");
        let name = table(&table_of(&format!("read_csv('{blob}')")), &[]).unwrap().unwrap();
        let spec = spec(&name).unwrap();
        assert_eq!((spec.urls.as_slice(), spec.format.as_str()), ([blob.to_string()].as_slice(), "csv"));
        assert!(table(&table_of(&format!("'{blob}'")), &[]).is_err());
    }

    #[test]
    fn a_read_calls_refusals_carry_their_codes() {
        // (audit 10-31 L12: a page has no decoder of bzip2, so such a file is a feature it lacks, 0A000, not XX000)
        let urls = ["x.csv.bz2".to_string()];
        assert_eq!(crate::codes::of(&decoded_here(CompressionTypeVariant::BZIP2, false, &urls).unwrap_err()), "0A000");
        assert!(decoded_here(CompressionTypeVariant::BZIP2, true, &urls).is_ok() && decoded_here(CompressionTypeVariant::GZIP, false, &urls).is_ok());
        // (its siblings: what a call is given, refused 22023, as Postgres refuses a bad argument)
        assert_eq!(crate::codes::of(&compression_named("lzma").unwrap_err()), "22023");
        assert_eq!(crate::codes::of(&format_of("x.txt", &[]).unwrap_err()), "22023");
        assert_eq!(crate::codes::of(&name_options("parquet", "x.parquet.gz").unwrap_err()), "22023");
        let schema: SchemaRef = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        assert_eq!(crate::codes::of(&retyped(&schema, &[("zip".into(), DataType::Utf8)], false).unwrap_err()), "42703");
    }
}
