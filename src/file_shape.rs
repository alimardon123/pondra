//! What a file shows of how it is written, for the options a statement doesn't give: a CSV's delimiter, comment mark and header line, and
//! whether a JSON file holds one object a line, a list of them or objects over several lines, all as DuckDB finds them. A file's first
//! bytes are looked at once, and what they show is written into the spec's options: everything after that (`file_format`, the header names,
//! a cluster's slices) reads explicit options, and nothing finds them again.

use crate::ext_names::{compression, file_format, Found, Spec, CSV_OPTIONS};
use anyhow::Result;
use bytes::Bytes;
use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::common::DataFusionError;
use datafusion::datasource::file_format::csv::CsvFormat;
use datafusion::execution::cache::cache_manager::{CachedFileMetadataEntry, FileMetadata};
use datafusion::error::Result as DfResult;
use datafusion::execution::SessionState;
use datafusion::object_store::path::Path;
use datafusion::object_store::ObjectStoreExt;
use futures::stream::BoxStream;
use futures::{stream, StreamExt, TryStreamExt};
use std::sync::Arc;

/// The delimiters DuckDB looks for, in the order a tie goes by.
const DELIMS: [u8; 4] = [b',', b'|', b';', b'\t'];
/// What is read of a CSV file to find its shape: 64 KB, or up to a MB while no line's end has its quotes even.
const SAMPLE: usize = 64 * 1024;
const LIMIT: usize = 1024 * 1024;
/// The records a trial reads at most.
const RECORDS: usize = 1000;
/// What is read of a JSON file to see its form (its first line, nearly always), and of how many files: those its columns are inferred from.
const HEAD: usize = 4096;
const FILES: usize = 16;

/// `spec` with what `found`'s files show, for the options it doesn't give: a CSV's delimiter, comment mark and header line from the first
/// file with bytes, a JSON's form from each of the first ones (`json_lines::Rows` tells each file's form itself, so one that isn't an
/// object a line is enough). Any other format's is `spec` as it is.
pub async fn settled(state: &SessionState, spec: &Spec, found: &[Found]) -> Result<Spec> {
    let mut out = spec.clone();
    let mut files = found.iter().filter(|f| f.object.size > 0);
    match spec.format.as_str() {
        // (a statement that gives `newlines_in_values` says it, and needs no look; one that gives the delimiter and header still
        // looks, for a quoted value over lines)
        "csv" if !spec.options.contains_key("newlines_in_values") => {
            if let Some(file) = files.next() {
                out.options.extend(shape(state, spec, file).await?);
            }
        }
        "json" if spec.options.get("format").is_none_or(|f| f == "auto") => {
            let each = files.take(FILES).map(|f| shape(state, spec, f)).collect::<Vec<_>>();
            let each: Vec<Vec<(String, String)>> = stream::iter(each).buffered(FILES).try_collect().await?;
            out.options.extend(each.into_iter().flatten().take(1));
        }
        _ => {}
    }
    Ok(out)
}

/// The delimiter a spec gives, under any of its names, in the order `file_format` takes them.
fn delim_of(spec: &Spec) -> Option<&String> { ["delim", "sep", "delimiter"].iter().find_map(|k| spec.options.get(*k)) }

/// The options one file shows, none of which `spec` gives, looked at once until the file changes.
async fn shape(state: &SessionState, spec: &Spec, file: &Found) -> Result<Vec<(String, String)>> {
    let how: Vec<(String, String)> = CSV_OPTIONS.iter().chain(&["compression", "columns"]).filter_map(|o| Some((o.to_string(), spec.options.get(*o)?.clone()))).collect();
    let kept = state.runtime_env().cache_manager.get_file_metadata_cache();
    let key = Path::from(format!("{}#shape", file.object.location)); // (beside the file's `Header`, under a key of its own)
    let known = kept.get(&key).filter(|c| c.is_valid_for(&file.object) && c.meta.e_tag == file.object.e_tag);
    if let Some(s) = known.as_ref().and_then(|c| c.file_metadata.as_any().downcast_ref::<Shape>()).filter(|s| s.how == how && s.of == file.full()) {
        return Ok(s.found.clone());
    }
    let found = if spec.format == "json" {
        let (head, whole) = head(spec, file, |got| got.len() >= HEAD).await?;
        crate::json_lines::form(&head, whole).map(|f| ("format".to_string(), f.to_string())).into_iter().collect()
    } else {
        let (bytes, quoted) = sample(spec, file).await?;
        let mut found = match &bytes {
            Some(bytes) if !(delim_of(spec).is_some() && spec.options.contains_key("header")) => csv_shape(state, spec, bytes).await,
            _ => vec![],
        };
        // (read whole: a range of the file could cut a value that holds line ends, or a file with none in a MB may hold them past it)
        if bytes.is_none() || quoted {
            found.push(("newlines_in_values".to_string(), "true".to_string()));
        }
        found
    };
    kept.put(&key, CachedFileMetadataEntry::new(file.object.clone(), Arc::new(Shape { of: file.full(), how, found: found.clone() })));
    Ok(found)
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

/// The first bytes of a file as its compression reads them, until `enough` says so of what is read, and whether they are the whole file.
async fn head(spec: &Spec, file: &Found, mut enough: impl FnMut(&[u8]) -> bool) -> Result<(Vec<u8>, bool)> {
    let read = file.store.get(&file.object.location).await?.into_stream().map_err(|e| DataFusionError::ObjectStore(Box::new(e))).boxed();
    let mut bytes = compression(spec)?.convert_stream(read)?;
    let mut got = vec![];
    while let Some(chunk) = bytes.try_next().await? {
        got.extend_from_slice(&chunk);
        if enough(&got) {
            return Ok((got, false));
        }
    }
    Ok((got, true))
}

/// A CSV's first records: its first bytes, cut back to the end of its last record (a line's end in a quoted value ends none), or the
/// whole file. None when no record ends within a MB. Also whether a line's end fell inside a quoted value in what was read.
async fn sample(spec: &Spec, file: &Found) -> Result<(Option<Bytes>, bool)> {
    let mut records = Records::new(&syntax(spec), true);
    let (mut seen, mut end) = (0, None);
    let (mut got, whole) = head(spec, file, |got| {
        if let Some(k) = records.feed(&got[seen..]) {
            end = Some(seen + k);
        }
        seen = got.len();
        got.len() >= LIMIT || (got.len() >= SAMPLE && end.is_some())
    }).await?;
    let quoted = records.line_in_value();
    if !whole {
        let Some(end) = end else { return Ok((None, quoted)) };
        got.truncate(end);
    }
    Ok((Some(got.into()), quoted))
}

/// The marks a CSV file is written with, as far as they decide where its records end: its quote, its escape (none, or one that isn't
/// the quote), its delimiters (the one a spec gives, else each of `DELIMS`, for a sample whose delimiter isn't known yet) and its
/// comment mark.
#[derive(Clone, Debug)]
pub struct Syntax {
    pub quote: u8,
    pub escape: Option<u8>,
    pub delims: Vec<u8>,
    pub comment: Option<u8>,
}

/// The syntax a spec gives its CSV files: the marks it names, and `DELIMS` where it names no delimiter.
pub fn syntax(spec: &Spec) -> Syntax {
    let byte = |k: &str| spec.options.get(k).and_then(|v| v.bytes().next());
    Syntax {
        quote: byte("quote").unwrap_or(b'"'),
        escape: byte("escape"),
        delims: delim_of(spec).and_then(|d| d.bytes().next()).map_or_else(|| DELIMS.to_vec(), |d| vec![d]),
        comment: byte("comment"),
    }
}

/// The syntax a CSV format reads its files with.
pub fn syntax_of(csv: &CsvFormat) -> Syntax {
    let o = csv.options();
    Syntax { quote: o.quote, escape: o.escape, delims: vec![o.delimiter], comment: o.comment }
}

/// A byte order mark, which a file may begin with: its bytes are no record's.
const BOM: [u8; 3] = [0xEF, 0xBB, 0xBF];

/// A CSV file's records, read as csv-core reads them to find where each ends. A quote opens a quoted value only at a field's start
/// (the file's, after a byte order mark if it has one, a line's, or one after a delimiter), a doubled quote inside one stays in it, and
/// an escape that isn't the quote skips the byte after it inside one; outside a value an escape is a plain byte. A line's end outside a
/// value ends a record, a `\r` alone too. A comment line holds no quotes. `line_in_value` says a line's end fell inside a value.
pub struct Records {
    syntax: Syntax,
    /// How many bytes of a byte order mark have come, while the file's start may hold one (None: none is looked for).
    bom: Option<usize>,
    /// At a field's start, and at a line's start.
    field: bool,
    line: bool,
    /// Inside a quoted value; after a quote inside one (a doubled quote stays in it, any other byte ends it); after an escape inside one.
    open: bool,
    closing: bool,
    skip: bool,
    /// In a comment line.
    comment: bool,
    /// A `\r` has ended a record: it ended there, unless a `\n` comes next (a `\r\n` is one line's end).
    cr: bool,
    breaks: bool,
}

impl Records {
    /// The records of bytes that begin a record: the file's start (`at_start`, where a byte order mark may be) or a record's start in
    /// the middle of it.
    pub fn new(syntax: &Syntax, at_start: bool) -> Records {
        Records { syntax: syntax.clone(), bom: at_start.then_some(0), field: true, line: true, open: false, closing: false, skip: false, comment: false, cr: false, breaks: false }
    }

    /// Reads `chunk`, the next of the bytes: the place in it after the last record's end, where a record ends in it (None where none does).
    pub fn feed(&mut self, chunk: &[u8]) -> Option<usize> {
        let mut end = None;
        for (i, &b) in chunk.iter().enumerate() {
            if std::mem::take(&mut self.cr) && b != b'\n' {
                end = Some(i);
            }
            if !self.bom(b) && self.byte(b) {
                end = Some(i + 1);
            }
        }
        end
    }

    /// Whether a line's end fell inside a quoted value in what has been read.
    pub fn line_in_value(&self) -> bool { self.breaks }

    /// Whether `b` is one of a byte order mark's bytes at the file's start.
    fn bom(&mut self, b: u8) -> bool {
        let Some(n) = self.bom else { return false };
        self.bom = None;
        match BOM.get(n) {
            Some(&want) if want == b => {
                self.bom = (n + 1 < BOM.len()).then_some(n + 1);
                true
            }
            _ => false,
        }
    }

    /// Reads one byte; true when it is a `\n` that ends a record.
    fn byte(&mut self, b: u8) -> bool {
        if self.open && self.closing {
            self.closing = false;
            if b == self.syntax.quote {
                return false; // (a doubled quote: still in the value)
            }
            self.open = false; // (the value ended at the quote before `b`, which is read outside it)
        }
        if self.open {
            if b == b'\n' || b == b'\r' {
                self.breaks = true;
            }
            if std::mem::take(&mut self.skip) {
                return false;
            }
            if b == self.syntax.quote {
                self.closing = true;
            } else if self.syntax.escape == Some(b) {
                self.skip = true;
            }
            return false;
        }
        let (field, line) = (std::mem::take(&mut self.field), std::mem::take(&mut self.line));
        match b {
            b'\n' => {
                self.comment = false;
                self.field = true;
                self.line = true;
                true
            }
            b'\r' => {
                self.cr = true;
                self.comment = false;
                self.field = true;
                self.line = true;
                false
            }
            _ if self.comment => false,
            _ if line && self.syntax.comment == Some(b) => {
                self.comment = true;
                false
            }
            _ if self.syntax.delims.contains(&b) => {
                self.field = true;
                false
            }
            _ if field && b == self.syntax.quote => {
                self.open = true;
                false
            }
            _ => false,
        }
    }
}

/// `input`'s bytes in pieces that each end a record: a piece is the bytes up to a record's end, and what is left when the input ends
/// comes last. A value over several lines is one record, so it is never cut in two.
pub fn record_pieces(input: BoxStream<'static, DfResult<Bytes>>, syntax: &Syntax, at_start: bool) -> BoxStream<'static, DfResult<Bytes>> {
    let state = (input.fuse(), Records::new(syntax, at_start), Vec::<u8>::new());
    stream::try_unfold(state, |(mut input, mut records, mut rest)| async move {
        loop {
            let Some(chunk) = input.next().await else {
                if rest.is_empty() {
                    return Ok::<_, DataFusionError>(None);
                }
                return Ok(Some((Bytes::from(std::mem::take(&mut rest)), (input, records, rest))));
            };
            let chunk = chunk?;
            let Some(k) = records.feed(&chunk) else {
                rest.extend_from_slice(&chunk);
                continue;
            };
            rest.extend_from_slice(&chunk[..k]);
            let piece = std::mem::take(&mut rest);
            rest.extend_from_slice(&chunk[k..]);
            if !piece.is_empty() {
                return Ok(Some((Bytes::from(piece), (input, records, rest))));
            }
        }
    })
    .boxed()
}

/// What the sample shows, as the options to write: the delimiter, when none is given and a trial reads two columns or more, else a
/// comment mark `#` (with a delimiter, when none is given, for a sample whose lines start with one), and whether the first line is a
/// header (when none is given). Nothing is written for a delimiter that isn't one character: the reader refuses it.
async fn csv_shape(state: &SessionState, spec: &Spec, sample: &Bytes) -> Vec<(String, String)> {
    let mut found = vec![];
    let given = delim_of(spec);
    let plain: Vec<u8> = match given {
        Some(d) if d.len() == 1 => d.bytes().collect(),
        Some(_) => return found,
        None => DELIMS.iter().copied().filter(|d| sample.contains(d)).collect(),
    };
    match pick(state, spec, sample, &plain, None).await {
        Some(d) => {
            if given.is_none() {
                found.push(("delim".to_string(), char_of(d)));
            }
        }
        None if !spec.options.contains_key("comment") && sample.split(|b| *b == b'\n').any(|l| l.starts_with(b"#")) => {
            let candidates = if given.is_some() { plain.clone() } else { DELIMS.to_vec() };
            if let Some(d) = pick(state, spec, sample, &candidates, Some(b'#')).await {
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
async fn pick(state: &SessionState, spec: &Spec, sample: &Bytes, delims: &[u8], comment: Option<u8>) -> Option<u8> {
    let mut best: Option<((usize, usize), u8)> = None;
    for &d in delims {
        let opts: Vec<(String, String)> = [("delim", Some(d)), ("comment", comment)].into_iter().filter_map(|(k, b)| Some((k.to_string(), char_of(b?)))).collect();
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
async fn trial(state: &SessionState, spec: &Spec, sample: &Bytes, extra: &[(String, String)], header: bool) -> Option<Schema> {
    let mut copy = spec.clone();
    for k in ["all_varchar", "types", "columns"] {
        copy.options.remove(k);
    }
    copy.options.insert("header".to_string(), header.to_string());
    copy.options.extend(extra.iter().cloned());
    let format = file_format(&copy, state).ok()?;
    let csv = crate::file_numbers::csv_format(format.as_ref())?;
    csv.infer_schema_from_stream(state, RECORDS, stream::iter([Ok(sample.clone())])).await.ok().map(|(schema, _)| schema)
}

/// Whether the sample's first line is a header, by the trials with and without one, in this order: the declared `columns` are its
/// names; a column is text without it and not with it; the first cell is blank, the others text, and the first Int64 with it (pandas'
/// and R's index column); a column is neither text nor untyped without it (no header); else a header unless a cell is blank. None
/// when a trial fails: no header is written then.
async fn header(state: &SessionState, spec: &Spec, sample: &Bytes, found: &[(String, String)]) -> Option<bool> {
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
    use datafusion::prelude::{SessionConfig, SessionContext};

    const MB: usize = 1024 * 1024;

    /// The names, types and rows (NULL as `NULL`) of `files`, read with `options` as a query reads them, in the session `ctx`.
    async fn read_in(ctx: SessionContext, format: &str, files: &[(&str, Vec<u8>)], options: &[(&str, &str)]) -> anyhow::Result<(String, String, String)> {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        for (name, bytes) in files {
            store.put(&Path::from(format!("f/{name}")), PutPayload::from(Bytes::from(bytes.clone()))).await?;
        }
        ctx.register_object_store(&url::Url::parse("mem://").unwrap(), store);
        let options: std::collections::BTreeMap<String, String> = options.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        let declared = match options.get("columns") {
            Some(c) => Some(crate::write::declared(c).await?),
            None => None,
        };
        let spec = Spec { urls: files.iter().map(|(name, _)| format!("mem:///f/{name}")).collect(), format: format.to_string(), options };
        let (columns, files, settled) = files_table(&ctx.state(), &spec, declared, &[], None, &outside, |_| None).await?;
        let schema = crate::answer::schema(&columns)?;
        let mut rows = vec![];
        for b in read(&ctx, &files.iter().collect::<Vec<_>>(), &schema, &settled).await?.collect().await? {
            let cell = |c: &datafusion::arrow::array::ArrayRef, r| if c.is_null(r) { "NULL".to_string() } else { array_value_to_string(c, r).unwrap() };
            rows.extend((0..b.num_rows()).map(|r| b.columns().iter().map(|c| cell(c, r)).collect::<Vec<_>>().join(",")));
        }
        let (names, types): (Vec<String>, Vec<String>) = columns.into_iter().unzip();
        Ok((names.join(" "), types.join(" "), rows.join(" ")))
    }

    /// `read_in` in a session of its own, which the read must succeed in.
    async fn read_as(format: &str, files: &[(&str, Vec<u8>)], options: &[(&str, &str)]) -> (String, String, String) { read_in(SessionContext::new(), format, files, options).await.unwrap() }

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
            ("1,x\n2,y\n", vec![("all_varchar", "true")], "column0 column1", "Utf8 Utf8", "1,x 2,y"),
            ("1,x\n2,y\n", vec![("columns", "id BIGINT, v VARCHAR")], "id v", "Int64 Utf8", "1,x 2,y"),
            ("id,v\n1,x\n", vec![("columns", "id BIGINT, v VARCHAR")], "id v", "Int64 Utf8", "1,x"),
            ("country,2019,2020\nUS,1,2\n", vec![("columns", "country VARCHAR, \"2019\" BIGINT, \"2020\" BIGINT")], "country 2019 2020", "Utf8 Int64 Int64", "US,1,2"),
            ("n,t\n5,0001-01-01 00:00:00\n", vec![], "n t", "Int64 Timestamp(µs)", "5,0001-01-01T00:00:00"),
            ("n,s\n007,5\" pipe\n8,x\n", vec![], "n s", "Utf8 Utf8", "007,5\" pipe 8,x"),
            ("a\r1\r2\r", vec![], "a", "Int64", "1 2"),
            ("a|b\n1|2\n# end\n3|4\n", vec![], "a b", "Int64 Int64", "1,2 3,4"),
            // (a value over lines: its file is read whole, and so is one whose line ends are in its first MB)
            ("a,b\n\"x\ny\",2\n", vec![], "a b", "Utf8 Int64", "x\ny,2"),
            ("a,b\n1,\"x\ny\"\n", vec![("newlines_in_values", "true")], "a b", "Int64 Utf8", "1,x\ny"),
            ("a,b\n\"x\ny\",2", vec![], "a b", "Utf8 Int64", "x\ny,2"), // (no line end at the end)
            ("a|b\n\"x\ny\"|2\n", vec![("delim", "|"), ("header", "true")], "a b", "Utf8 Int64", "x\ny,2"),
            ("a,b\n'x\ny',2\n", vec![("quote", "'")], "a b", "Utf8 Int64", "x\ny,2"),
            ("a,b\n5\" pipe,3\n", vec![], "a b", "Utf8 Int64", "5\" pipe,3"),
            ("a\n5\" pipe\n3\n", vec![], "a", "Utf8", "5\" pipe 3"),
            ("a,b\n\"x\\\",2\n3,4\n", vec![], "a b", "Utf8 Int64", "x\\,2 3,4"), // (no escape: the `\` is a plain byte)
            ("a,b\n1,2", vec![], "a b", "Int64 Int64", "1,2"),
        ];
        for (text, options, names, types, rows) in cases {
            let (n, t, r) = read_as("csv", &[("x.csv", text.as_bytes().to_vec())], &options).await;
            assert_eq!((n.as_str(), t.as_str(), r.as_str()), (names, types, rows), "{text:?} {options:?}");
        }
    }

    /// The first file with bytes says how the others are written, whatever their compression.
    #[tokio::test]
    async fn a_folder_s_first_file_with_bytes_shows_its_shape() {
        let packed = |text: &str| {
            use std::io::Write;
            let mut gz = flate2::write::GzEncoder::new(vec![], flate2::Compression::default());
            gz.write_all(text.as_bytes()).unwrap();
            gz.finish().unwrap()
        };
        let rows = read_as("csv", &[("a.csv", vec![]), ("b.csv", b"1;x\n2;y\n".to_vec()), ("c.csv", b"3;z\n".to_vec())], &[]).await;
        assert_eq!(rows, ("column0 column1".into(), "Int64 Utf8".into(), "1,x 2,y 3,z".into()));
        let rows = read_as("csv", &[("a.csv.gz", packed("1|x\n2|y\n"))], &[("compression", "gzip")]).await;
        assert_eq!(rows, ("column0 column1".into(), "Int64 Utf8".into(), "1,x 2,y".into()));
        let rows = read_as("json", &[("a.json", b"{\"a\": 1}\n".to_vec()), ("b.json", b"[{\"a\": 2}, {\"a\": 3}]".to_vec())], &[]).await;
        assert_eq!(rows, ("a".into(), "Int64".into(), "1 2 3".into()), "one list among them is enough");
    }

    /// A file whose first MB has no record's end shows nothing: it is read as it was, with a comma and a header.
    #[tokio::test]
    async fn a_file_that_shows_nothing_is_read_as_it_was() {
        let long = format!("a,b\n\"{}\",2\n", "x\n".repeat(LIMIT));
        let (names, types, _) = read_as("csv", &[("x.csv", long.into_bytes())], &[]).await;
        assert_eq!((names.as_str(), types.as_str()), ("a b", "Utf8 Int64"));
    }

    /// Where a record ends, as csv-core finds it, and whether a line's end fell inside a value: a quote opens a value only at a field's
    /// start, a doubled quote stays in one, an escape inside one skips the byte after it (none here, or one that isn't the quote).
    #[test]
    fn records_end_where_csv_core_ends_them() {
        let plain = Syntax { quote: b'"', escape: None, delims: vec![b','], comment: None };
        let escaped = Syntax { escape: Some(b'\\'), ..plain.clone() };
        let comment = Syntax { comment: Some(b'#'), ..plain.clone() };
        let cases: Vec<(&Syntax, bool, &[u8], Option<usize>, bool)> = vec![
            (&plain, false, &b"5\" pipe,3\n"[..], Some(10), false), // (a quote inside an unquoted value is a plain byte)
            (&plain, false, &b"\"a\n\"\"b\"\n"[..], Some(8), true), // (a doubled quote stays in the value)
            (&plain, false, &b"\"x\\\",2\n"[..], Some(7), false), // (`\` is a plain byte with no escape)
            (&escaped, false, &b"\"x\\\"\n,2\n"[..], None, true), // (the escaped quote doesn't close the value)
            (&plain, false, &b"a\rb\r"[..], Some(2), false), // (a `\r` alone ends a record, once the byte after it shows so)
            (&plain, false, &b"a\r\nb\n"[..], Some(5), false), // (`\r\n` is one line's end)
            (&plain, false, &b"x,\"\n"[..], None, true), // (a quote after a delimiter opens a value)
            (&comment, false, &b"#\"\n1,2\n"[..], Some(7), false), // (a comment line holds no quotes)
            (&plain, true, &b"\xEF\xBB\xBF\"a\nb\"\n"[..], Some(9), true), // (a byte order mark is no record's, and no field's start is lost to it)
        ];
        for (syntax, at_start, text, end, breaks) in cases {
            let mut records = Records::new(syntax, at_start);
            assert_eq!((records.feed(text), records.line_in_value()), (end, breaks), "{text:?}");
        }
    }

    /// The pieces a file is cut in end each one at a record's end, whatever the chunks it comes in: joined, they are the file.
    #[tokio::test]
    async fn a_file_is_cut_in_pieces_that_end_records_whatever_the_chunks() {
        let syntax = Syntax { quote: b'"', escape: None, delims: vec![b','], comment: None };
        let text: &[u8] = b"a,\"x\ny\"\nb,\"5\" pipe\"\r\n\"q\"\"\n\",c\n# not\n";
        for size in [1, 2, 7, text.len()] {
            let chunks: Vec<DfResult<Bytes>> = text.chunks(size).map(|c| Ok(Bytes::copy_from_slice(c))).collect();
            let pieces: Vec<Bytes> = record_pieces(stream::iter(chunks).boxed(), &syntax, true).try_collect().await.unwrap();
            assert_eq!(pieces.concat(), text.to_vec(), "chunks of {size}");
            for (k, piece) in pieces.iter().enumerate() {
                assert_eq!(Records::new(&syntax, k == 0).feed(piece), Some(piece.len()), "piece {k} of chunks of {size}");
            }
        }
    }

    /// A value over three lines in a file of 1 KB, 12 KB or 3 MB reads as one value, its rows around it as they are.
    #[tokio::test]
    async fn a_value_over_three_lines_is_one_value_in_a_file_of_any_size() {
        for size in [1024, 12 * 1024, 3 * MB] {
            let mut text = String::from("id,text\n1,\"a\nb\nc\"\n");
            let mut rows = 1;
            while text.len() < size {
                rows += 1;
                text += &format!("{rows},plain\n");
            }
            let (names, types, read) = read_as("csv", &[("x.csv", text.into_bytes())], &[]).await;
            assert_eq!((names.as_str(), types.as_str()), ("id text", "Int64 Utf8"), "{size}");
            assert_eq!(read.split(' ').count(), rows, "{size}");
            assert!(read.starts_with("1,a\nb\nc "), "{size}");
        }
    }

    /// A file of 12 MB whose values hold line ends only past its first 5 MB is read in ranges, one of which would cut such a value: it is
    /// refused (22P04), unless the statement says `newlines_in_values`, and then it is read right.
    #[tokio::test]
    async fn a_value_past_the_sample_is_refused_unless_the_option_is_given() {
        let session = || SessionContext::new_with_config(SessionConfig::new().with_target_partitions(4).with_repartition_file_min_size(MB));
        let mut text = String::from("id,text\n");
        let mut rows = 0;
        while text.len() < 5 * MB {
            text += &format!("{rows},{}\n", "p".repeat(90));
            rows += 1;
        }
        while text.len() < 12 * MB {
            text += &format!("{rows},\"a\nb\"\n");
            rows += 1;
        }
        let file = [("big.csv", text.into_bytes())];
        let refused = read_in(session(), "csv", &file, &[]).await.unwrap_err();
        assert_eq!(crate::codes::of(&refused), "22P04");
        let (_, _, read) = read_in(session(), "csv", &file, &[("newlines_in_values", "true")]).await.unwrap();
        assert_eq!(read.split(' ').count(), rows);
        assert!(read.contains("a\nb"));
    }

    /// A file of 12 MB with one `5" pipe` value is read in ranges, and right: a quote in an unquoted value ends no range's record.
    #[tokio::test]
    async fn a_quote_in_an_unquoted_value_is_read_right_in_ranges() {
        let session = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(4).with_repartition_file_min_size(MB));
        let mut text = String::from("id,text\n");
        let mut rows = 0;
        while text.len() < 12 * MB {
            let cell = if rows == 1000 { "5\" pipe".to_string() } else { "p".repeat(90) };
            text += &format!("{rows},{cell}\n");
            rows += 1;
        }
        let (_, _, read) = read_in(session, "csv", &[("big.csv", text.into_bytes())], &[]).await.unwrap();
        assert_eq!(read.split(' ').count(), rows);
        assert!(read.contains("5\" pipe"));
    }
}
