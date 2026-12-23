//! A CSV file's delimiter, comment mark and header line, found as DuckDB finds them, for the options a statement doesn't give.
//! The first file with bytes is sampled once, and what the sample shows is written into the spec's options: everything after that
//! (`file_format`, the header names, a cluster's slices) reads explicit options, and nothing finds them again.

use crate::ext_names::{compression, file_format, Found, Spec, CSV_OPTIONS};
use anyhow::Result;
use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::common::DataFusionError;
use datafusion::datasource::file_format::csv::CsvFormat;
use datafusion::execution::cache::cache_manager::{CachedFileMetadataEntry, FileMetadata};
use datafusion::execution::SessionState;
use datafusion::object_store::path::Path;
use datafusion::object_store::ObjectStoreExt;
use futures::{stream, StreamExt, TryStreamExt};
use std::sync::Arc;

/// The delimiters DuckDB looks for, in the order a tie goes by.
const DELIMS: [u8; 4] = [b',', b'|', b';', b'\t'];
/// What is read of a file to find its shape: 64 KB, or up to a MB while no line's end has its quotes even.
const SAMPLE: usize = 64 * 1024;
const LIMIT: usize = 1024 * 1024;
/// The records a trial reads at most.
const RECORDS: usize = 1000;

/// `spec` with the options it doesn't give found from `found`'s first file with bytes: the delimiter, a comment mark, and whether the
/// first line is a header. Any format but CSV's is `spec` as it is.
pub async fn settled(state: &SessionState, spec: &Spec, found: &[Found]) -> Result<Spec> {
    let given_delim = ["delim", "sep", "delimiter"].iter().any(|k| spec.options.contains_key(*k));
    if spec.format != "csv" || (given_delim && spec.options.contains_key("header")) {
        return Ok(spec.clone());
    }
    let Some(file) = found.iter().find(|f| f.object.size > 0) else { return Ok(spec.clone()) };
    let how: Vec<(String, String)> = CSV_OPTIONS.iter().chain(&["compression", "columns"]).filter_map(|o| Some((o.to_string(), spec.options.get(*o)?.clone()))).collect();
    let kept = state.runtime_env().cache_manager.get_file_metadata_cache();
    let key = Path::from(format!("{}#shape", file.object.location)); // (beside the file's `Header`, under a key of its own)
    let hit = kept
        .get(&key)
        .filter(|c| c.is_valid_for(&file.object) && c.meta.e_tag == file.object.e_tag)
        .and_then(|c| c.file_metadata.as_any().downcast_ref::<Shape>().filter(|s| s.how == how && s.of == file.full()).map(|s| s.found.clone()));
    let found_now = match hit {
        Some(f) => f,
        None => {
            let Some(sample) = sample(spec, file).await? else { return Ok(spec.clone()) };
            let f = find(state, spec, &sample).await;
            kept.put(&key, CachedFileMetadataEntry::new(file.object.clone(), Arc::new(Shape { of: file.full(), how, found: f.clone() })));
            f
        }
    };
    Ok(with(spec, found_now))
}

/// What `settled` found for a file, kept in the session's cache of footers as `Header` is: the file's URL, the options it was given, and
/// what it found.
struct Shape {
    of: String,
    how: Vec<(String, String)>,
    found: Vec<(String, String)>,
}

impl FileMetadata for Shape {
    fn as_any(&self) -> &dyn std::any::Any { self }
    fn memory_size(&self) -> usize { self.of.len() + self.how.iter().chain(&self.found).map(|(k, v)| 48 + k.len() + v.len()).sum::<usize>() }
    fn extra_info(&self) -> datafusion::common::HashMap<String, String> { Default::default() }
}

/// `spec` with the found options, for those it doesn't give.
fn with(spec: &Spec, found: Vec<(String, String)>) -> Spec {
    let mut out = spec.clone();
    for (k, v) in found {
        out.options.entry(k).or_insert(v);
    }
    out
}

/// The first bytes of a file, as its compression reads them, cut back to the end of a line whose quotes are even (a quoted cell with a
/// line's end in it is not a line's end). A file that ends before the cut is whole. None when no such line ends within a MB.
async fn sample(spec: &Spec, file: &Found) -> Result<Option<Vec<u8>>> {
    let quote = spec.options.get("quote").and_then(|q| q.bytes().next()).unwrap_or(b'"');
    let read = file.store.get(&file.object.location).await?.into_stream().map_err(|e| DataFusionError::ObjectStore(Box::new(e))).boxed();
    let mut bytes = compression(spec)?.convert_stream(read)?;
    let (mut got, mut seen, mut quotes, mut whole) = (Vec::new(), 0, 0usize, None::<usize>);
    let mut eof = false;
    loop {
        let Some(chunk) = bytes.try_next().await? else {
            eof = true;
            break;
        };
        got.extend_from_slice(&chunk);
        for i in seen..got.len() {
            if got[i] == quote {
                quotes += 1;
            } else if got[i] == b'\n' && quotes % 2 == 0 {
                whole = Some(i + 1);
            }
        }
        seen = got.len();
        if got.len() >= LIMIT || (got.len() >= SAMPLE && whole.is_some()) {
            break;
        }
    }
    if eof {
        return Ok(Some(got));
    }
    Ok(whole.map(|end| {
        got.truncate(end);
        got
    }))
}

/// What the sample shows, as the options to write: the delimiter, when none is given and a trial reads two columns or more, else a
/// comment mark `#` (with a delimiter, when none is given, for a sample whose lines start with one), and whether the first line is a
/// header (when none is given). Nothing is written for a delimiter that isn't one character: the reader refuses it.
async fn find(state: &SessionState, spec: &Spec, sample: &[u8]) -> Vec<(String, String)> {
    let mut found = vec![];
    let given = spec.options.get("delim").or(spec.options.get("sep")).or(spec.options.get("delimiter"));
    let plain: Vec<u8> = match given {
        Some(d) if d.len() == 1 => d.bytes().collect(),
        Some(_) => return found,
        None => DELIMS.iter().copied().filter(|d| sample.contains(d)).collect(),
    };
    match pick(state, spec, sample, &[], &plain, None).await {
        Some(d) => {
            if given.is_none() {
                found.push(("delim".to_string(), char_of(d)));
            }
        }
        None if !spec.options.contains_key("comment") && sample.split(|b| *b == b'\n').any(|l| l.starts_with(b"#")) => {
            let candidates = if given.is_some() { plain.clone() } else { DELIMS.to_vec() };
            if let Some(d) = pick(state, spec, sample, &[], &candidates, Some(b'#')).await {
                found.push(("comment".to_string(), "#".to_string()));
                if given.is_none() {
                    found.push(("delim".to_string(), char_of(d)));
                }
            }
        }
        None => {}
    }
    if !spec.options.contains_key("header") {
        if let Some(h) = header(state, spec, sample, &found).await {
            found.push(("header".to_string(), h.to_string()));
        }
    }
    found
}

fn char_of(b: u8) -> String { (b as char).to_string() }

/// The delimiter among `delims` (with `comment` as the comment mark, when one is given) whose trial reads the most columns, two or more. A
/// tie goes to the one whose first line read as a header has more columns that are neither text nor untyped (`Last,First;Age` over
/// `Doe,John;5` is `;`), then to the earlier one.
async fn pick(state: &SessionState, spec: &Spec, sample: &[u8], extra: &[(String, String)], delims: &[u8], comment: Option<u8>) -> Option<u8> {
    let mut best: Option<((usize, usize), u8)> = None;
    for &d in delims {
        let mut opts = extra.to_vec();
        opts.push(("delim".to_string(), char_of(d)));
        if let Some(c) = comment {
            opts.push(("comment".to_string(), char_of(c)));
        }
        let Some(all) = trial(state, spec, sample, &opts, false).await else { continue };
        let columns = all.fields().len();
        if columns < 2 {
            continue;
        }
        let typed = trial(state, spec, sample, &opts, true).await.map_or(0, |rest| rest.fields().iter().filter(|f| !matches!(f.data_type(), DataType::Utf8 | DataType::Null)).count());
        if best.is_none_or(|(score, _)| (columns, typed) > score) {
            best = Some(((columns, typed), d));
        }
    }
    best.map(|(_, d)| d)
}

/// The columns a CSV reader infers from `sample`, read with `extra` over `spec`'s options, the first line a header or not. The types are
/// the reader's own, so `all_varchar`, `types` and `columns` are left out. None when the reader refuses the sample, say for records of
/// different lengths.
async fn trial(state: &SessionState, spec: &Spec, sample: &[u8], extra: &[(String, String)], header: bool) -> Option<Schema> {
    let mut copy = spec.clone();
    for k in ["all_varchar", "types", "columns"] {
        copy.options.remove(k);
    }
    copy.options.insert("header".to_string(), header.to_string());
    copy.options.extend(extra.iter().cloned());
    let format = file_format(&copy, state).ok()?;
    let csv = format.downcast_ref::<CsvFormat>()?;
    let lines: [datafusion::error::Result<bytes::Bytes>; 1] = [Ok(bytes::Bytes::copy_from_slice(sample))];
    csv.infer_schema_from_stream(state, RECORDS, stream::iter(lines)).await.ok().map(|(schema, _)| schema)
}

/// Whether the sample's first line is a header, by the trials with and without one, in this order: the declared `columns` are its
/// names; a column is text without it and not with it; the first cell is blank, the others text, and the first Int64 with it (pandas'
/// and R's index column); a column is neither text nor untyped without it (no header); else a header unless a cell is blank. None
/// when a trial fails: no header is written then.
async fn header(state: &SessionState, spec: &Spec, sample: &[u8], found: &[(String, String)]) -> Option<bool> {
    let all = trial(state, spec, sample, found, false).await?;
    let rest = trial(state, spec, sample, found, true).await?;
    let names: Vec<String> = rest.fields().iter().map(|f| f.name().clone()).collect();
    if let Some(columns) = spec.options.get("columns") {
        let declared = crate::write::declared(columns).await.ok()?;
        if declared.len() == names.len() && declared.iter().zip(&names).all(|(d, n)| d.name().trim().eq_ignore_ascii_case(n.trim())) {
            return Some(true);
        }
    }
    let text = |t: &DataType| *t == DataType::Utf8;
    let untyped = |t: &DataType| *t == DataType::Null;
    let (without, with) = (all.fields(), rest.fields());
    if without.iter().zip(with.iter()).any(|(a, r)| text(a.data_type()) && !text(r.data_type()) && !untyped(r.data_type())) {
        return Some(true);
    }
    let first_blank = names.first()?.trim().is_empty();
    if first_blank && without.iter().skip(1).all(|a| text(a.data_type())) && with.first().is_some_and(|r| *r.data_type() == DataType::Int64) {
        return Some(true);
    }
    if without.iter().any(|a| !text(a.data_type()) && !untyped(a.data_type())) {
        return Some(false);
    }
    Some(!names.iter().any(|n| n.trim().is_empty()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ext_names::{files_table, outside, read};
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::object_store::{memory::InMemory, ObjectStore, PutPayload};
    use datafusion::prelude::SessionContext;

    /// The names, types and rows (NULL as `NULL`) of the one file of `text` read with `options`, as a query reads it.
    async fn read_as(text: &str, options: &[(&str, &str)]) -> (Vec<String>, Vec<String>, Vec<Vec<String>>) {
        let ctx = SessionContext::new();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        store.put(&Path::from("f/x.csv"), PutPayload::from(bytes::Bytes::from(text.to_string()))).await.unwrap();
        ctx.register_object_store(&url::Url::parse("mem://").unwrap(), store);
        let spec = Spec { urls: vec!["mem:///f/x.csv".to_string()], format: "csv".to_string(), options: options.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect() };
        let (columns, files, settled) = files_table(&ctx.state(), &spec, None, &[], None, &outside, |_| None).await.unwrap();
        let schema = crate::answer::schema(&columns).unwrap();
        let batches = read(&ctx, &files.iter().collect::<Vec<_>>(), &schema, &settled).await.unwrap().collect().await.unwrap();
        let mut rows = vec![];
        for b in &batches {
            for r in 0..b.num_rows() {
                rows.push(b.columns().iter().map(|c| if c.is_null(r) { "NULL".to_string() } else { array_value_to_string(c, r).unwrap() }).collect());
            }
        }
        (columns.iter().map(|c| c.0.clone()).collect(), columns.iter().map(|c| c.1.clone()).collect(), rows)
    }

    /// A file of `text` with `options` reads as DuckDB reads it: its names, types and rows.
    #[tokio::test]
    async fn a_csv_file_is_read_with_the_shape_duckdb_finds() {
        let cases: Vec<(&str, Vec<(&str, &str)>, &str, &str, &str)> = vec![
            ("1,x\n2,y\n3,z\n", vec![], "column0 column1", "Int64 Utf8", "1,x 2,y 3,z"),
            ("a|b\n1|2\n", vec![], "a b", "Int64 Int64", "1,2"),
            ("a;b\n2,5;x\n3,5;y\n", vec![], "a b", "Utf8 Utf8", "2,5,x 3,5,y"),
            ("a,b;c\n1,2;3\n", vec![], "a b;c", "Int64 Utf8", "1,2;3"),
            ("Last,First;Age\nDoe,John;5\n", vec![], "Last,First Age", "Utf8 Int64", "Doe,John,5"),
            ("1,NULL\n2,3\n", vec![], "1 NULL", "Int64 Int64", "2,3"),
            ("x,\ny,\n", vec![], "column0 column1", "Utf8 Utf8", "x,NULL y,NULL"),
            ("a,b,\n1,2,\n", vec![], "a b column2", "Int64 Int64 Utf8", "1,2,NULL"),
            ("country,2019,2020\nUS,1,2\n", vec![], "column0 column1 column2", "Utf8 Int64 Int64", "country,2019,2020 US,1,2"),
            (",name,city\n0,Bob,Paris\n", vec![], "column0 name city", "Int64 Utf8 Utf8", "0,Bob,Paris"),
            ("a,a\n1,2\n", vec![], "a a_1", "Int64 Int64", "1,2"),
            ("# made by x\na,b\n1,2\n", vec![], "a b", "Int64 Int64", "1,2"),
            ("a,b\n\"x,1\",\"2\n3\"\n", vec![], "a b", "Utf8 Utf8", "x,1,2\n3"),
            ("01234\n00012\n", vec![], "column0", "Utf8", "01234 00012"),
            ("a\r\n1\r\n", vec![], "a", "Int64", "1"),
            ("1,2\n", vec![("header", "true")], "1 2", "Utf8 Utf8", ""),
            ("1;2\n", vec![("delim", ",")], "1;2", "Utf8", ""),
            ("a,b\n1,2\n", vec![("all_varchar", "true")], "a b", "Utf8 Utf8", "1,2"),
        ];
        for (text, options, names, types, rows) in cases {
            let (n, t, r) = read_as(text, &options).await;
            let shown: Vec<String> = r.iter().map(|row| row.join(",")).collect();
            assert_eq!(n.join(" "), names, "names of {text:?} {options:?}");
            assert_eq!(t.join(" "), types, "types of {text:?} {options:?}");
            assert_eq!(shown.join(" "), rows, "rows of {text:?} {options:?}");
        }
    }
}
