//! What a file shows of how it is written, for the options a statement doesn't give: a CSV's delimiter, comment mark and header line, and
//! whether a JSON file holds one object a line, a list of them or objects over several lines, all as DuckDB finds them. A file's first
//! bytes are looked at once, and what they show is written into the spec's options: everything after that (`file_format`, the header names,
//! a cluster's slices) reads explicit options, and nothing finds them again. The bytes themselves go on to what infers the file's columns
//! (`Begun`), so a look costs a file no request of its own.

use crate::csv_guess::Guess;
use crate::ext_names::{compression, file_format, Found, Spec, CSV_OPTIONS};
use crate::json_lines::{whole_rows, Ends};
use crate::unpacked::unpacked;
use anyhow::Result;
use bytes::Bytes;
use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::catalog::Session;
use datafusion::common::config::CsvOptions;
use datafusion::common::DataFusionError;
use datafusion::datasource::file_format::csv::CsvFormat;
use datafusion::datasource::file_format::file_compression_type::FileCompressionType;
use datafusion::execution::cache::cache_manager::{CachedFileMetadataEntry, FileMetadata};
use datafusion::error::Result as DfResult;
use datafusion::execution::SessionState;
use datafusion::object_store::path::Path;
use datafusion::object_store::{CopyOptions, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta, ObjectStore, ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result as StoreResult};
use futures::stream::BoxStream;
use futures::{stream, StreamExt, TryStreamExt};
use std::collections::HashMap;
use std::future::Future;
use std::ops::Range;
use std::sync::{Arc, Mutex, PoisonError};

/// The delimiters DuckDB looks for, in the order a tie goes by.
const DELIMS: [u8; 4] = [b',', b'|', b';', b'\t'];
/// What is read of a CSV file to find its shape: 64 KB and the lines its columns are inferred from, or a MB (also while no line's end has
/// its quotes even).
const SAMPLE: usize = 64 * 1024;
const LIMIT: usize = 1024 * 1024;
/// The records a trial reads at most, as many as a file's columns are inferred from.
const RECORDS: usize = 1000;
/// What is read of a JSON file to see its form (its first line, nearly always), and of how many files: those its columns are inferred from.
/// The first one, whose lines may be all that are inferred from, is read as a CSV is.
const HEAD: usize = 4096;
const FILES: usize = 32;
/// What is looked at of a text file besides its first records, for its columns' types (`look`): pieces of it, at so many places.
const PIECE: u64 = 16 * 1024;
const PLACES: usize = 8;

/// The files a listing's columns are guessed from, of those that hold anything: all of up to 32, else the first sixteen and as many evenly
/// among the rest, the last one too. The first one where none does.
pub fn looked(found: &[Found]) -> Vec<&Found> {
    let files: Vec<&Found> = found.iter().filter(|f| f.object.size > 0).collect();
    match files.len() {
        0 => found.iter().take(1).collect(),
        n if n > FILES => (0..FILES / 2).chain((1..=FILES / 2).map(|k| FILES / 2 - 1 + k * (n - FILES / 2) / (FILES / 2))).map(|k| files[k]).collect(),
        _ => files,
    }
}

/// How much of a text file is looked at for its columns' types: its first records (neither), all of it, or its first records and what
/// is at these places.
#[derive(Default)]
pub struct Look {
    pub whole: bool,
    pub places: Vec<Range<u64>>,
}

/// The look at a file of `size` bytes, one of so many `files` that are looked at: whole where that is no more than its places' pieces are,
/// else places evenly over it, the last at its end. The more files, the fewer places in each; none where a line's end may be in a row
/// (not `lines`).
pub fn look(size: u64, files: usize, lines: bool) -> Look {
    let n = (2 * PLACES / files.max(1)).clamp(1, PLACES) as u64;
    match size <= n * PIECE {
        true => Look { whole: true, places: vec![] },
        false if !lines => Look::default(),
        false => Look { whole: false, places: (1..=n).map(|k| size / n * k + size % n * k / n).map(|end| end - PIECE..end).collect() },
    }
}

/// What is at `places` of the file at `at`. Nothing where its server reads no part of a file by itself: what isn't looked at is the scan's.
pub async fn read_at(store: &Arc<dyn ObjectStore>, at: &Path, places: &[Range<u64>]) -> StoreResult<Vec<(Range<u64>, Bytes)>> {
    if places.is_empty() {
        return Ok(vec![]);
    }
    match store.get_ranges(at, places).await {
        Ok(read) => Ok(places.iter().cloned().zip(read).collect()),
        Err(e) if crate::store_says::sends_whole(&e.to_string()) => Ok(vec![]),
        Err(e) => Err(e),
    }
}

/// The whole lines in what was `read` at the places of a file of `size` bytes, past its first `known` ones: from after a piece's
/// first line's end there (`ends`) to its last one, or to the file's.
pub fn lines_of(read: Vec<(Range<u64>, Bytes)>, size: u64, known: u64, ends: impl Fn(u8) -> bool) -> Vec<Bytes> {
    let lines = |(at, piece): (Range<u64>, Bytes)| {
        let past = known.saturating_sub(at.start) as usize;
        let from = past + piece.get(past..)?.iter().position(|b| ends(*b))? + 1;
        let to = if at.end == size { piece.len() } else { piece.iter().rposition(|b| ends(*b))? + 1 };
        (from < to).then(|| piece.slice(from..to))
    };
    read.into_iter().filter_map(lines).collect()
}

/// Whether a value over lines is in whole `lines` of a CSV: a place that begins inside one says nothing of the columns.
pub fn over_lines(lines: &[Bytes], syntax: &Syntax) -> bool {
    lines.iter().any(|lines| {
        let mut records = Records::new(syntax, false);
        records.feed(lines);
        records.line_in_value()
    })
}

/// `file`'s columns as `guess` finds them, read as `how` says: kept until the file changes, beside its `Shape`, under a key of their own.
/// A store that gives a file no tag of its own content has them guessed again.
pub async fn kept_columns<E>(state: &dyn Session, file: &ObjectMeta, how: String, guess: impl Future<Output = std::result::Result<Schema, E>>) -> std::result::Result<Schema, E> {
    let cache = state.runtime_env().cache_manager.get_file_metadata_cache();
    let key = Path::from(format!("{}#columns", file.location));
    let kept = cache.get(&key).filter(|c| c.is_valid_for(file) && file.e_tag.is_some() && c.meta.e_tag == file.e_tag);
    if let Some(c) = kept.as_ref().and_then(|c| c.file_metadata.as_any().downcast_ref::<Guessed>()).filter(|c| c.how == how) {
        return Ok(c.schema.clone());
    }
    let schema = guess.await?;
    if file.e_tag.is_some() {
        cache.put(&key, CachedFileMetadataEntry::new(file.clone(), Arc::new(Guessed { how, schema: schema.clone() })));
    }
    Ok(schema)
}

/// What `kept_columns` keeps.
struct Guessed {
    how: String,
    schema: Schema,
}

impl FileMetadata for Guessed {
    fn as_any(&self) -> &dyn std::any::Any { self }
    fn memory_size(&self) -> usize { self.how.len() + self.schema.fields().size() }
    fn extra_info(&self) -> datafusion::common::HashMap<String, String> { Default::default() }
}

/// `spec` with what `found`'s files show, for the options it doesn't give: a CSV's delimiter, comment mark and header line from the first
/// file with bytes, a JSON's form from each of the first ones (`json_lines::Rows` tells each file's form itself, so one that isn't an
/// object a line is enough). Any other format's is `spec` as it is. What was read of them is the start of their next read, through the
/// store `found` has them in after this.
pub async fn settled(state: &SessionState, spec: &Spec, found: &mut [Found]) -> Result<Spec> {
    let mut out = spec.clone();
    let files: Vec<&Found> = looked(found).into_iter().filter(|f| f.object.size > 0).collect();
    let looks = match spec.format.as_str() {
        // (a statement that gives `newlines_in_values` says it, and needs no look; one that gives the delimiter and header still
        // looks, for a quoted value over lines)
        "csv" if !spec.options.contains_key("newlines_in_values") => 1,
        "json" if spec.options.get("format").is_none_or(|f| f == "auto") => FILES,
        _ => return Ok(out),
    };
    let each = files.iter().take(looks).enumerate().map(|(k, f)| shape(state, spec, f, k == 0, files.len())).collect::<Vec<_>>();
    let each: Vec<(Vec<(String, String)>, Option<Read>)> = stream::iter(each).buffered(FILES).try_collect().await?;
    let (mut shown, mut starts) = (None, HashMap::new());
    for (f, (shows, read)) in files.iter().zip(each) {
        starts.extend(read.map(|read| (f.object.location.clone(), (f.object.clone(), read))));
        shown = shown.or(Some(shows).filter(|s| !s.is_empty()));
    }
    out.options.extend(shown.into_iter().flatten());
    if let Some(inner) = found.first().map(|f| f.store.clone()).filter(|_| !starts.is_empty()) {
        let begun: Arc<dyn ObjectStore> = Arc::new(Begun { inner: inner.clone(), starts });
        found.iter_mut().filter(|f| Arc::ptr_eq(&f.store, &inner)).for_each(|f| f.store = begun.clone());
    }
    Ok(out)
}

/// What was read of a file to see its shape: its first bytes, and what is at the places its columns' types are guessed from too (`look`).
#[derive(Clone, Debug, Default)]
struct Read {
    start: Vec<Bytes>,
    places: Vec<(Range<u64>, Bytes)>,
}

/// The store of files whose first bytes were read to see their shape: a read of such a file from its start gets those bytes, and the
/// store is asked for the rest only once a reader goes past them.
#[derive(Debug)]
struct Begun {
    inner: Arc<dyn ObjectStore>,
    starts: HashMap<Path, (ObjectMeta, Read)>,
}

impl std::fmt::Display for Begun {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "{}", self.inner) }
}

#[async_trait::async_trait]
impl ObjectStore for Begun {
    async fn get_opts(&self, at: &Path, options: GetOptions) -> StoreResult<GetResult> {
        let from_the_start = matches!(options, GetOptions { range: None, head: false, version: None, if_match: None, if_none_match: None, if_modified_since: None, if_unmodified_since: None, .. });
        let Some((meta, Read { start, .. })) = self.starts.get(at).filter(|_| from_the_start).cloned() else { return self.inner.get_opts(at, options).await };
        let (inner, at, size) = (self.inner.clone(), at.clone(), meta.size);
        let from: u64 = start.iter().map(|b| b.len() as u64).sum();
        let rest = stream::once(async move {
            Ok::<_, datafusion::object_store::Error>(match from < size {
                true => inner.get_opts(&at, GetOptions { range: Some((from..size).into()), ..options }).await.map(crate::buckets::streamed)?,
                false => stream::empty().boxed(),
            })
        }).try_flatten();
        let payload = GetResultPayload::Stream(stream::iter(start.into_iter().map(Ok)).chain(rest).boxed());
        Ok(GetResult { payload, meta, range: 0..size, attributes: Default::default() })
    }

    async fn get_ranges(&self, at: &Path, ranges: &[Range<u64>]) -> StoreResult<Vec<Bytes>> {
        let read = self.starts.get(at).map_or(&[][..], |(_, read)| &read.places);
        let known = ranges.iter().map(|r| read.iter().find(|(at, _)| at == r).map(|(_, bytes)| bytes.clone())).collect::<Option<Vec<_>>>();
        match known {
            Some(known) => Ok(known),
            None => self.inner.get_ranges(at, ranges).await,
        }
    }

    async fn put_opts(&self, at: &Path, payload: PutPayload, options: PutOptions) -> StoreResult<PutResult> { self.inner.put_opts(at, payload, options).await }

    async fn put_multipart_opts(&self, at: &Path, options: PutMultipartOptions) -> StoreResult<Box<dyn MultipartUpload>> { self.inner.put_multipart_opts(at, options).await }

    fn delete_stream(&self, locations: BoxStream<'static, StoreResult<Path>>) -> BoxStream<'static, StoreResult<Path>> { self.inner.delete_stream(locations) }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, StoreResult<ObjectMeta>> { self.inner.list(prefix) }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> StoreResult<ListResult> { self.inner.list_with_delimiter(prefix).await }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> StoreResult<()> { self.inner.copy_opts(from, to, options).await }
}

/// The delimiter a spec gives, under any of its names, in the order `file_format` takes them.
fn delim_of(spec: &Spec) -> Option<&String> { ["delim", "sep", "delimiter"].iter().find_map(|k| spec.options.get(*k)) }

/// The options one file shows, none of which `spec` gives, looked at once until the file changes: with them the stored bytes that were read
/// to see them, None when they were known. `first`: the file its columns are inferred from first, of so many `files`.
async fn shape(state: &SessionState, spec: &Spec, file: &Found, first: bool, files: usize) -> Result<(Vec<(String, String)>, Option<Read>)> {
    let how: Vec<(String, String)> = CSV_OPTIONS.iter().chain(&["compression", "columns"]).filter_map(|o| Some((o.to_string(), spec.options.get(*o)?.clone()))).collect();
    let kept = state.runtime_env().cache_manager.get_file_metadata_cache();
    let key = Path::from(format!("{}#shape", file.object.location)); // (beside the file's `Header`, under a key of its own)
    let known = kept.get(&key).filter(|c| c.is_valid_for(&file.object) && c.meta.e_tag == file.object.e_tag);
    if let Some(s) = known.as_ref().and_then(|c| c.file_metadata.as_any().downcast_ref::<Shape>()).filter(|s| s.how == how && s.of == file.full()) {
        return Ok((s.found.clone(), None));
    }
    // (no type is guessed where every column is declared, and no place of a compressed file can be read by itself)
    let guessed = !spec.options.contains_key("columns") && compression(spec)? == FileCompressionType::UNCOMPRESSED;
    let look = if guessed { look(file.object.size, files, true) } else { Look::default() };
    let mut start = vec![];
    let found = async {
        if spec.format == "json" {
            let (head, whole) = head(spec, file, &mut start, |got, lines| !look.whole && got.len() >= HEAD && (!first || enough(got, lines))).await?;
            return Ok(crate::json_lines::form(&head, whole).map(|f| ("format".to_string(), f.to_string())).into_iter().collect());
        }
        let (bytes, quoted) = sample(state, spec, file, look.whole, &mut start).await?;
        let mut found = match &bytes {
            Some(bytes) if !(delim_of(spec).is_some() && spec.options.contains_key("header")) => csv_shape(state, spec, bytes).await,
            _ => vec![],
        };
        // (read whole: a range of the file could cut a value that holds line ends, or a file with none in a MB may hold them past it)
        if bytes.is_none() || quoted {
            found.push(("newlines_in_values".to_string(), "true".to_string()));
        }
        Ok(found)
    };
    // (at the same time: on a bucket the two take one round trip)
    let places = async { Ok::<_, anyhow::Error>(read_at(&file.store, &file.object.location, &look.places).await?) };
    let (mut found, places): (Vec<(String, String)>, _) = futures::try_join!(found, places)?;
    if spec.format == "csv" && !found.iter().any(|(k, _)| k == "newlines_in_values") {
        let syntax = syntax(state, spec)?;
        if over_lines(&lines_of(places.clone(), file.object.size, 0, |b| syntax.ends(b)), &syntax) {
            found.push(("newlines_in_values".to_string(), "true".to_string())); // (past the first records)
        }
    }
    kept.put(&key, CachedFileMetadataEntry::new(file.object.clone(), Arc::new(Shape { of: file.full(), how, found: found.clone() })));
    Ok((found, Some(Read { start, places })))
}

/// Whether what is read of a file, with that many lines' ends in it, is what its columns are inferred from too.
fn enough(got: &[u8], lines: usize) -> bool { got.len() >= LIMIT || (got.len() >= SAMPLE && lines > RECORDS) }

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

/// The first bytes of a file as its compression reads them, until `done` says so of what is read and its lines' ends, and whether they are
/// the whole file. `read` gets the bytes as they are stored.
async fn head(spec: &Spec, file: &Found, read: &mut Vec<Bytes>, mut done: impl FnMut(&[u8], usize) -> bool) -> Result<(Vec<u8>, bool)> {
    let kept = Arc::new(Mutex::new(vec![]));
    let keeps = kept.clone();
    let stored = file.store.get(&file.object.location).await?.into_stream().map_err(|e| DataFusionError::ObjectStore(Box::new(e)));
    let stored = stored.inspect_ok(move |chunk| keeps.lock().unwrap_or_else(PoisonError::into_inner).push(chunk.clone())).boxed();
    let mut bytes = unpacked(compression(spec)?, stored, file.object.location.filename().unwrap_or_default())?;
    let (mut got, mut lines, mut whole) = (vec![], 0, true);
    while let Some(chunk) = bytes.try_next().await? {
        lines += chunk.iter().filter(|b| **b == b'\n').count();
        got.extend_from_slice(&chunk);
        if done(&got, lines) {
            whole = false;
            break;
        }
    }
    drop(bytes);
    read.append(&mut kept.lock().unwrap_or_else(PoisonError::into_inner));
    Ok((got, whole))
}

/// A CSV's first records: its first bytes, cut back to the end of its last record (a line's end in a quoted value ends none), or the
/// whole file (always where it is looked at `whole`). None when no record ends within a MB. Also whether a line's end fell inside a quoted
/// value in what was read.
async fn sample(state: &SessionState, spec: &Spec, file: &Found, whole: bool, read: &mut Vec<Bytes>) -> Result<(Option<Bytes>, bool)> {
    let mut records = Records::new(&syntax(state, spec)?, true);
    let (mut seen, mut end) = (0, None);
    let (mut got, whole) = head(spec, file, read, |got, lines| {
        if let Some(k) = records.feed(&got[seen..]) {
            end = Some(seen + k);
        }
        seen = got.len();
        !whole && enough(got, lines) && (got.len() >= LIMIT || end.is_some())
    }).await?;
    let quoted = records.line_in_value();
    if !whole {
        let Some(end) = end else { return Ok((None, quoted)) };
        got.truncate(end);
    }
    Ok((Some(got.into()), quoted))
}

/// The marks a CSV file is written with, as far as they decide where its records end: its quote, its escape (one that isn't the
/// quote), its delimiters (the one a spec gives, else each of `DELIMS`, for a sample whose delimiter isn't known yet), its comment
/// mark, and the byte that ends a record where the spec says one.
#[derive(Clone, Debug)]
pub struct Syntax {
    pub quote: u8,
    pub escape: Option<u8>,
    pub delims: Vec<u8>,
    pub comment: Option<u8>,
    pub end: Option<u8>,
}

impl Syntax {
    /// Whether `b` ends a line.
    pub fn ends(&self, b: u8) -> bool { self.end.map_or(matches!(b, b'\n' | b'\r'), |e| b == e) }
}

/// The syntax a CSV format's options read its files with.
pub fn syntax_of(o: &CsvOptions) -> Syntax {
    Syntax { quote: o.quote, escape: o.escape.filter(|e| *e != o.quote), delims: vec![o.delimiter], comment: o.comment, end: o.terminator }
}

/// The syntax a spec gives its CSV files, with every delimiter a file may have where it names none.
fn syntax(state: &SessionState, spec: &Spec) -> Result<Syntax> {
    let format = file_format(spec, state)?;
    let Some(csv) = crate::file_numbers::csv_format(format.as_ref()) else { anyhow::bail!("{} files have no quotes", spec.format) };
    let mut syntax = syntax_of(csv.options());
    if delim_of(spec).is_none() {
        syntax.delims = DELIMS.to_vec();
    }
    Ok(syntax)
}

/// A byte order mark, which a file may begin with: its bytes are no record's.
const BOM: &[u8] = &[0xEF, 0xBB, 0xBF];

/// Where a CSV file's records end, as csv-core reads them. A quote opens a value at a field's start only, a doubled quote inside one
/// stays in it, and an escape skips the byte after it inside one; anywhere else both are plain bytes, and so are a comment line's. A
/// line's end outside a value ends a record. It looks at the quotes and at the bytes before them, so a file without quotes is read as
/// fast as they are looked for.
#[derive(Debug)]
pub struct Records {
    syntax: Syntax,
    /// How much of a byte order mark has come, while the file's start may hold one.
    bom: Option<usize>,
    /// The byte before the next one, outside a value; a line's end where a record starts.
    before: u8,
    /// The first byte of the line it is in, outside a value.
    first: Option<u8>,
    /// Inside a value; after a quote in one (a second quote stays in it, any other byte ended it before); after an escape in one.
    open: bool,
    closing: bool,
    escaped: bool,
    breaks: bool,
}

impl Records {
    /// The records of bytes that begin with one: a file's start (`at_start`: after its byte order mark, if it has one), or a record's.
    pub fn new(syntax: &Syntax, at_start: bool) -> Records {
        Records { syntax: syntax.clone(), bom: at_start.then_some(0), before: b'\n', first: None, open: false, closing: false, escaped: false, breaks: false }
    }

    /// Whether a line's end fell inside a value in what has been read.
    pub fn line_in_value(&self) -> bool { self.breaks }

    /// Whether what has been read ends inside a value.
    pub fn in_value(&self) -> bool { self.open && !self.closing }

    /// Whether `b` ends a line.
    fn ends(&self, b: u8) -> bool { self.syntax.ends(b) }

    /// Reads `chunk`, the next of the bytes: the place in it after the last record's end, where one ends in it.
    pub fn feed(&mut self, chunk: &[u8]) -> Option<usize> {
        let (mut at, mut end) = (0, None);
        while let Some(n) = self.bom {
            let Some(b) = chunk.get(at) else { return None };
            self.bom = (BOM[n] == *b && n + 1 < BOM.len()).then_some(n + 1);
            at += usize::from(BOM[n] == *b);
        }
        while at < chunk.len() {
            let b = chunk[at];
            if std::mem::take(&mut self.closing) {
                self.open = b == self.syntax.quote;
                self.before = self.syntax.quote;
                at += usize::from(self.open);
            } else if std::mem::take(&mut self.escaped) {
                self.breaks |= self.ends(b);
                at += 1;
            } else if self.open {
                let marks = [Some(self.syntax.quote), self.syntax.escape];
                let next = marks.into_iter().flatten().filter_map(|m| next(&chunk[at..], m)).min().map_or(chunk.len(), |k| at + k);
                self.breaks = self.breaks || chunk[at..next].iter().any(|b| self.ends(*b));
                self.closing = chunk.get(next) == Some(&self.syntax.quote);
                self.escaped = next < chunk.len() && !self.closing;
                at = next + 1;
            } else {
                let next = next(&chunk[at..], self.syntax.quote).map_or(chunk.len(), |k| at + k);
                let plain = &chunk[at..next];
                let line = plain.iter().rposition(|b| self.ends(*b));
                if let Some(k) = line {
                    end = Some(at + k + 1);
                    self.first = None;
                }
                self.first = self.first.or_else(|| chunk.get(line.map_or(at, |k| at + k + 1)).copied());
                self.before = plain.last().copied().unwrap_or(self.before);
                if next < chunk.len() {
                    let starts = self.ends(self.before) || self.syntax.delims.contains(&self.before);
                    let comment = self.syntax.comment.is_some() && self.first == self.syntax.comment;
                    self.open = starts && !comment;
                    self.before = self.syntax.quote;
                }
                at = next + 1;
            }
        }
        end
    }

    /// These records as what cuts a file's text in pieces.
    pub fn cuts(mut self) -> Ends { Ends::At(Box::new(move |bytes| self.feed(bytes))) }
}

/// Where `b` first is in `bytes`: a block that hasn't it is passed in one look.
fn next(bytes: &[u8], b: u8) -> Option<usize> {
    const BLOCK: usize = 512;
    let (k, block) = bytes.chunks(BLOCK).enumerate().find(|(_, block)| block.contains(&b))?;
    Some(k * BLOCK + block.iter().position(|x| *x == b)?)
}

/// The bytes a range of a file is read by, checked as they pass: a range ends at the first line's end from its last byte on
/// (`AlignedBoundaryStream`), and where that is inside a value the range's last row and the next one's first would be halves of one row.
/// A range starts right where the one before it ended right, so the first wrong end is always seen.
#[derive(Debug)]
pub struct Cut {
    records: Records,
    /// The place of the next byte, and whether the range's first record has begun (it does after the first line's end).
    at: u64,
    begun: bool,
    /// The range's last byte: the cut is at the first line's end from it on. None once it is passed.
    last: Option<u64>,
}

impl Cut {
    /// The check of the bytes `start..end` of a file.
    pub fn new(syntax: &Syntax, start: u64, end: u64) -> Cut {
        Cut { records: Records::new(syntax, start == 0), at: start.saturating_sub(1), begun: start == 0, last: Some(end - 1) }
    }

    /// Reads `chunk`, the next of the bytes read for the range. False where the range ends inside a value.
    pub fn passes(&mut self, chunk: &[u8]) -> bool {
        let (Some(last), from) = (self.last, self.at) else { return true };
        self.at += chunk.len() as u64;
        let end = self.records.syntax.end.unwrap_or(b'\n');
        let ends = |b: &u8| *b == end;
        let mut start = 0;
        if !self.begun {
            let Some(k) = chunk.iter().position(ends) else { return true };
            (self.begun, start) = (true, k + 1);
            if from + start as u64 > last {
                self.last = None; // (no record begins in the range: it has no rows)
                return true;
            }
        }
        let tail = (last.saturating_sub(from) as usize).min(chunk.len());
        let Some(k) = chunk[tail..].iter().position(ends) else {
            self.records.feed(&chunk[start..]);
            return true;
        };
        self.last = None;
        self.records.feed(&chunk[start..tail + k]);
        !self.records.in_value()
    }
}

/// A CSV file's bytes as they are stored, read as its compression reads them, in pieces that each end a record. A value over several
/// lines is one record, so it is never cut in two.
pub fn pieces_of(stored: BoxStream<'static, DfResult<Bytes>>, csv: &CsvFormat, name: &str) -> DfResult<BoxStream<'static, DfResult<Bytes>>> {
    let bytes = unpacked(csv.options().compression.into(), stored, name)?;
    Ok(whole_rows(bytes, Records::new(&syntax_of(csv.options()), true).cuts(), 0))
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
    match pick(state, spec, sample, &plain, None) {
        Some(d) => {
            if given.is_none() {
                found.push(("delim".to_string(), char_of(d)));
            }
        }
        None if !spec.options.contains_key("comment") && sample.split(|b| *b == b'\n').any(|l| l.starts_with(b"#")) => {
            let candidates = if given.is_some() { plain.clone() } else { DELIMS.to_vec() };
            if let Some(d) = pick(state, spec, sample, &candidates, Some(b'#')) {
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
fn pick(state: &SessionState, spec: &Spec, sample: &Bytes, delims: &[u8], comment: Option<u8>) -> Option<u8> {
    let mut best: Option<((usize, usize), u8)> = None;
    for &d in delims {
        let opts: Vec<(String, String)> = [("delim", Some(d)), ("comment", comment)].into_iter().filter_map(|(k, b)| Some((k.to_string(), char_of(b?)))).collect();
        let Some(read) = trial(state, spec, sample, &opts) else { continue };
        let columns = read.names.len();
        if columns < 2 {
            continue;
        }
        let typed = read.plain(true).iter().filter(|t| !matches!(t, DataType::Utf8 | DataType::Null)).count();
        if best.is_none_or(|(score, _)| (columns, typed) > score) {
            best = Some(((columns, typed), d));
        }
    }
    best.map(|(_, d)| d)
}

/// What a CSV reader sees in `sample`, read with `extra` over `spec`'s options, its first record held apart: a header or not. None when
/// the reader refuses the sample, say for records of different lengths.
fn trial(state: &SessionState, spec: &Spec, sample: &Bytes, extra: &[(String, String)]) -> Option<Guess> {
    let mut copy = spec.clone();
    for k in ["all_varchar", "types", "columns"] {
        copy.options.remove(k);
    }
    copy.options.extend(extra.iter().cloned());
    let format = file_format(&copy, state).ok()?;
    let mut read = Guess::new(crate::file_numbers::csv_format(format.as_ref())?.options())?;
    if !read.feed(sample, false, RECORDS, false)? {
        read.feed(&[], true, RECORDS, false)?;
    }
    Some(read)
}

/// Whether the sample's first line is a header, by the columns with and without it, in this order: the declared `columns` are its
/// names; a column is text without it and not with it; the first cell is blank, the others text, and the first Int64 with it (pandas'
/// and R's index column); a column is neither text nor untyped without it (no header); else a header unless a cell is blank. None
/// when the trial fails: no header is written then.
async fn header(state: &SessionState, spec: &Spec, sample: &Bytes, found: &[(String, String)]) -> Option<bool> {
    let read = trial(state, spec, sample, found)?;
    let names = &read.names;
    if let Some(columns) = spec.options.get("columns") {
        let declared = crate::write::declared(columns).await.ok()?;
        if declared.len() == names.len() && declared.iter().zip(names).all(|(d, n)| d.name().trim().eq_ignore_ascii_case(n.trim())) {
            return Some(true);
        }
    }
    let text = |t: &DataType| *t == DataType::Utf8;
    let untyped = |t: &DataType| *t == DataType::Null;
    let (without, with) = (read.plain(false), read.plain(true));
    if without.iter().zip(&with).any(|(a, r)| text(a) && !text(r) && !untyped(r)) {
        return Some(true);
    }
    let first_blank = names.first()?.trim().is_empty();
    if first_blank && without.iter().skip(1).all(text) && with.first() == Some(&DataType::Int64) {
        return Some(true);
    }
    if without.iter().any(|a| !text(a) && !untyped(a)) {
        return Some(false);
    }
    Some(!names.iter().any(|n| n.trim().is_empty()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ext_names::{files_table, outside, read};
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::object_store::{chunked::ChunkedStore, memory::InMemory, GetRange};
    use datafusion::physical_plan::displayable;
    use datafusion::prelude::{col, DataFrame, SessionConfig, SessionContext};

    const MB: usize = 1024 * 1024;

    /// The names and types of `files`, and the read of them with `options`, as a query reads them in the session `ctx`.
    async fn frame_in(ctx: &SessionContext, format: &str, files: &[(&str, Vec<u8>)], options: &[(&str, &str)]) -> anyhow::Result<(String, String, DataFrame)> {
        let store: Arc<dyn ObjectStore> = Arc::new(ChunkedStore::new(Arc::new(InMemory::new()), 64 * 1024)); // (a file comes in pieces, as from a bucket)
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
        let read = read(ctx, &files.iter().collect::<Vec<_>>(), &schema, &settled).await?;
        let (names, types): (Vec<String>, Vec<String>) = columns.into_iter().unzip();
        Ok((names.join(" "), types.join(" "), read))
    }

    /// The rows of `read`, a NULL as `NULL`.
    async fn rows(read: DataFrame) -> anyhow::Result<String> {
        let mut rows = vec![];
        for b in read.collect().await? {
            let cell = |c: &datafusion::arrow::array::ArrayRef, r| if c.is_null(r) { "NULL".to_string() } else { array_value_to_string(c, r).unwrap() };
            rows.extend((0..b.num_rows()).map(|r| b.columns().iter().map(|c| cell(c, r)).collect::<Vec<_>>().join(",")));
        }
        Ok(rows.join(" "))
    }

    /// The names, types and rows of `files`.
    async fn read_as(format: &str, files: &[(&str, Vec<u8>)], options: &[(&str, &str)]) -> (String, String, String) {
        let (names, types, read) = frame_in(&SessionContext::new(), format, files, options).await.unwrap();
        (names, types, rows(read).await.unwrap())
    }

    /// The rows of one CSV file `text` of columns `id` and `text`, read in `ranges` ranges of as many as its size allows, or in one of four (a
    /// filter's input is cut in ranges, a bare read's isn't).
    async fn read_in(ranges: usize, text: &str, options: &[(&str, &str)]) -> anyhow::Result<String> {
        let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(if ranges == 1 { 4 } else { ranges }).with_repartition_file_min_size(MB));
        let (_, _, read) = frame_in(&ctx, "csv", &[("big.csv", text.as_bytes().to_vec())], options).await?;
        let read = read.filter(col("id").is_not_null())?;
        let plan = displayable(read.clone().create_physical_plan().await?.as_ref()).indent(false).to_string();
        assert!(plan.contains(&format!("file_groups={{{ranges} group")), "{plan}");
        rows(read).await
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

    /// A store that notes the first byte of each read asked of it, or `PLACES_OF` where many are asked at once.
    #[derive(Debug)]
    struct Noted(Arc<dyn ObjectStore>, Arc<Mutex<Vec<u64>>>);

    const PLACES_OF: u64 = u64::MAX;

    impl std::fmt::Display for Noted {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "{}", self.0) }
    }

    #[async_trait::async_trait]
    impl ObjectStore for Noted {
        async fn get_opts(&self, at: &Path, options: GetOptions) -> StoreResult<GetResult> {
            let from = match &options.range {
                Some(GetRange::Bounded(r)) => r.start,
                _ => 0,
            };
            if !options.head {
                self.1.lock().unwrap().push(from);
            }
            self.0.get_opts(at, options).await
        }
        async fn get_ranges(&self, at: &Path, ranges: &[Range<u64>]) -> StoreResult<Vec<Bytes>> {
            self.1.lock().unwrap().push(PLACES_OF);
            self.0.get_ranges(at, ranges).await
        }
        async fn put_opts(&self, at: &Path, payload: PutPayload, options: PutOptions) -> StoreResult<PutResult> { self.0.put_opts(at, payload, options).await }
        async fn put_multipart_opts(&self, at: &Path, options: PutMultipartOptions) -> StoreResult<Box<dyn MultipartUpload>> { self.0.put_multipart_opts(at, options).await }
        fn delete_stream(&self, locations: BoxStream<'static, StoreResult<Path>>) -> BoxStream<'static, StoreResult<Path>> { self.0.delete_stream(locations) }
        fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, StoreResult<ObjectMeta>> { self.0.list(prefix) }
        async fn list_with_delimiter(&self, prefix: Option<&Path>) -> StoreResult<ListResult> { self.0.list_with_delimiter(prefix).await }
        async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> StoreResult<()> { self.0.copy_opts(from, to, options).await }
    }

    /// A small file is looked at whole; the places of a larger one lie in it, apart from each other, the last at its end, fewer in each
    /// of several files.
    #[test]
    fn a_file_is_looked_at_all_over() {
        for files in 0..40 {
            for size in [0, 1, PIECE, PIECE + 1, 8 * PIECE, 8 * PIECE + 1, 10_000_019, 1 << 40] {
                let look = look(size, files, true);
                assert_eq!(look.whole, look.places.is_empty(), "{size} {files}");
                assert!(look.places.iter().all(|p| p.end - p.start == PIECE), "{size} {files}");
                assert!(look.places.windows(2).all(|p| p[0].end <= p[1].start), "{size} {files}");
                assert!(look.places.last().is_none_or(|p| p.end == size && look.places.len() == (16 / files.max(1)).clamp(1, 8)), "{size} {files}");
            }
        }
        assert!(look(1 << 30, 1, false).places.is_empty() && look(5, 1, false).whole);
    }

    /// Finding a file's shape and its columns asks the store for it once, whatever its format and compression, and at the same time once
    /// for the places over a large one; for the rest of it only where its first MB doesn't hold the rows its columns are inferred from,
    /// and from where that ended. The next statement asks for nothing until the file changes.
    #[tokio::test]
    async fn a_file_s_shape_and_columns_are_one_read() {
        let gz = |text: &str| {
            use std::io::Write;
            let mut gz = flate2::write::GzEncoder::new(vec![], flate2::Compression::default());
            gz.write_all(text.as_bytes()).unwrap();
            gz.finish().unwrap()
        };
        let csv = |rows: usize, pad: usize| (0..rows).fold("id,t\n".to_string(), |s, i| s + &format!("{i},{}\n", "x".repeat(pad)));
        let json = |rows: usize, pad: usize| (0..rows).fold(String::new(), |s, i| s + &format!("{{\"id\": {i}, \"t\": \"{}\"}}\n", "x".repeat(pad)));
        let list = "[{\"id\": 1, \"t\": \"a\"},\n {\"id\": 2, \"t\": \"b\"}]".to_string();
        let cases: Vec<(&str, &str, Vec<u8>, usize)> = vec![
            ("csv", "small.csv", csv(3, 5).into_bytes(), 1),
            ("csv", "big.csv", csv(60_000, 90).into_bytes(), 1),
            ("csv", "wide.csv", csv(1_200, 3_000).into_bytes(), 2),
            ("csv", "packed.csv.gz", gz(&csv(60_000, 90)), 1),
            ("json", "small.json", json(3, 5).into_bytes(), 1),
            ("json", "big.json", json(60_000, 90).into_bytes(), 1),
            ("json", "wide.json", json(1_200, 3_000).into_bytes(), 2),
            ("json", "list.json", list.into_bytes(), 1),
            ("json", "packed.json.gz", gz(&json(60_000, 90)), 1),
        ];
        for (format, name, bytes, reads) in cases {
            let (asked, ctx) = (Arc::new(Mutex::new(vec![])), SessionContext::new());
            let store: Arc<dyn ObjectStore> = Arc::new(ChunkedStore::new(Arc::new(InMemory::new()), 16 * 1024));
            store.put(&Path::from(name), PutPayload::from(Bytes::from(bytes))).await.unwrap();
            ctx.register_object_store(&url::Url::parse("mem://").unwrap(), Arc::new(Noted(store, asked.clone())));
            let options = name.ends_with(".gz").then(|| ("compression".to_string(), "gzip".to_string())).into_iter().collect();
            let spec = Spec { urls: vec![format!("mem:///{name}")], format: format.to_string(), options };
            for again in [false, true] {
                let (columns, ..) = files_table(&ctx.state(), &spec, None, &[], None, &outside, |_| None).await.unwrap();
                assert_eq!(columns.iter().map(|(n, t)| format!("{n} {t}")).collect::<Vec<_>>(), ["id Int64", "t Utf8"], "{name}");
                let (places, asked): (Vec<u64>, Vec<u64>) = std::mem::take(&mut *asked.lock().unwrap()).into_iter().partition(|from| *from == PLACES_OF);
                if again {
                    assert!(places.is_empty() && asked.is_empty(), "{name}: {asked:?}");
                    continue;
                }
                assert_eq!((asked.len(), asked[0]), (reads, 0), "{name}: {asked:?}");
                assert!(reads == 1 || asked[1] >= LIMIT as u64, "{name}: {asked:?}");
                assert_eq!(places.len(), usize::from(name.starts_with("big") || name.starts_with("wide")), "{name}");
            }
        }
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
        let plain = Syntax { quote: b'"', escape: None, delims: vec![b','], comment: None, end: None };
        let escaped = Syntax { escape: Some(b'\\'), ..plain.clone() };
        let comment = Syntax { comment: Some(b'#'), ..plain.clone() };
        let cases: Vec<(&Syntax, bool, &[u8], Option<usize>, bool)> = vec![
            (&plain, false, &b"5\" pipe,3\n"[..], Some(10), false), // (a quote inside an unquoted value is a plain byte)
            (&plain, false, &b"\"a\n\"\"b\"\n"[..], Some(8), true), // (a doubled quote stays in the value)
            (&plain, false, &b"\"x\\\",2\n"[..], Some(7), false), // (`\` is a plain byte with no escape)
            (&escaped, false, &b"\"x\\\"\n,2\n"[..], None, true), // (the escaped quote doesn't close the value)
            (&plain, false, &b"a\rb\rc"[..], Some(4), false), // (a `\r` alone ends a record)
            (&plain, false, &b"a\r\nb\n"[..], Some(5), false), // (`\r\n` is one line's end)
            (&plain, false, &b"x,\"\n"[..], None, true), // (a quote after a delimiter opens a value)
            (&comment, false, &b"#\"\n1,2\n"[..], Some(7), false), // (a comment line holds no quotes)
            (&plain, true, &b"\xEF\xBB\xBF\"a\nb\"\n"[..], Some(9), true), // (a byte order mark is no record's, and no field's start is lost to it)
        ];
        for (syntax, at_start, text, end, breaks) in cases {
            let mut records = Records::new(syntax, at_start);
            assert_eq!((records.feed(text), records.line_in_value()), (end, breaks), "{text:?}");
            // (whatever the chunks)
            let (mut records, mut last) = (Records::new(syntax, at_start), None);
            for (k, b) in text.iter().enumerate() {
                last = records.feed(std::slice::from_ref(b)).map(|_| k + 1).or(last);
            }
            assert_eq!((last, records.line_in_value()), (end, breaks), "{text:?}, a byte at a time");
        }
    }

    /// A range passes where it ends between two records, and not where it ends inside a value, wherever the file is cut in two and
    /// whatever the chunks: the bytes read are those `AlignedBoundaryStream` asks for.
    #[test]
    fn a_range_that_ends_inside_a_value_does_not_pass() {
        let plain = Syntax { quote: b'"', escape: None, delims: vec![b','], comment: None, end: None };
        let text = b"id,t\n1,\"a\nb\"\n2,5\" x\n3,\"c\"\"\nd\"\n4,e\n";
        let mut records = Records::new(&plain, true);
        let mut inside: Vec<bool> = text.iter().map(|b| { records.feed(std::slice::from_ref(b)); records.in_value() }).collect();
        inside.push(false);
        for cut in 1..text.len() {
            let ends_at = text[cut - 1..].iter().position(|b| *b == b'\n').map(|k| cut - 1 + k).unwrap();
            for size in [1, 3, text.len()] {
                let mut range = Cut::new(&plain, 0, cut as u64);
                let passes = text.chunks(size).map(|c| range.passes(c)).fold(true, |a, b| a && b);
                assert_eq!(passes, !inside[ends_at], "cut at {cut}, chunks of {size}");
            }
        }
        // (from a place past the first record on: the bytes before its first line's end aren't its own)
        assert!(Cut::new(&plain, 11, 18).passes(&text[10..]), "2's row is whole");
        assert!(!Cut::new(&plain, 11, 24).passes(&text[10..]), "3's value goes over the cut");
        assert!(Cut::new(&plain, 14, 18).passes(&text[13..]), "no row begins in it");
    }

    /// The pieces a file is cut in end each one at a record's end, whatever the chunks it comes in: joined, they are the file.
    #[tokio::test]
    async fn a_file_is_cut_in_pieces_that_end_records_whatever_the_chunks() {
        let syntax = Syntax { quote: b'"', escape: None, delims: vec![b','], comment: None, end: None };
        let text: &[u8] = b"a,\"x\ny\"\nb,\"5\" pipe\"\r\n\"q\"\"\n\",c\n# not\n";
        for size in [1, 2, 7, text.len()] {
            let chunks: Vec<Bytes> = text.chunks(size).map(Bytes::copy_from_slice).collect();
            for least in [0, 12] {
                let ends = Records::new(&syntax, true).cuts();
                let pieces: Vec<Bytes> = whole_rows(stream::iter(chunks.clone()).map(Ok).boxed(), ends, least).map(Result::unwrap).collect().await;
                assert_eq!(pieces.concat(), text.to_vec(), "chunks of {size}");
                for (k, piece) in pieces.iter().enumerate() {
                    assert_eq!(Records::new(&syntax, k == 0).feed(piece), Some(piece.len()), "piece {k} of chunks of {size}");
                    assert!(piece.len() >= least || k + 1 == pieces.len(), "piece {k} of chunks of {size}, {least} or more");
                }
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

    /// A quote in an unquoted value opens none where the names of files read by name are looked for either (a header with a quote in it is
    /// read with the rows after it).
    #[tokio::test]
    async fn a_quote_in_an_unquoted_value_is_read_right_in_files_read_by_name() {
        let files = [("a.csv", b"\"x\",y\n5\" pipe,2\n".to_vec()), ("b.csv", b"y,x\n3,z\n".to_vec())];
        let (names, _, read) = read_as("csv", &files, &[("union_by_name", "true")]).await;
        assert_eq!((names.as_str(), read.as_str()), ("x y", "5\" pipe,2 z,3"));
    }

    /// A compressed file of 4 MB is read in pieces, each a file of its own: every row once, in order, with values over several lines, and
    /// the header read once. A row with too many values is refused by its line in the whole file.
    #[tokio::test]
    async fn a_compressed_file_is_read_in_pieces() {
        let rows_of = |bad: Option<usize>| -> Vec<String> {
            let row = |i: usize| match i % 7 {
                _ if Some(i) == bad => format!("{i},x,one too many"),
                0 => format!("{i},\"a\n{i}\"\"b\""),
                _ => format!("{i},{}", "p".repeat(60 + i % 50)),
            };
            (0..45_000).map(row).collect()
        };
        let packed = |rows: &[String]| {
            let text = format!("id,text\n{}\n", rows.join("\n"));
            assert!(text.len() > 3 * MB);
            let mut gz = flate2::write::GzEncoder::new(vec![], flate2::Compression::fast());
            std::io::Write::write_all(&mut gz, text.as_bytes()).unwrap();
            [("x.csv.gz", "gzip", gz.finish().unwrap()), ("x.csv.zst", "zstd", zstd::encode_all(text.as_bytes(), 1).unwrap())]
        };
        let good = rows_of(None);
        let want: Vec<String> = good.iter().map(|r| r.replace("\"\"", "?").replace('"', "").replace('?', "\"")).collect();
        for (name, by, bytes) in packed(&good) {
            let (names, types, read) = frame_in(&SessionContext::new(), "csv", &[(name, bytes)], &[("compression", by)]).await.unwrap();
            assert_eq!((names.as_str(), types.as_str()), ("id text", "Int64 Utf8"), "{name}");
            assert!(rows(read.clone()).await.unwrap() == want.join(" "), "{name}");
            assert_eq!(rows(read.limit(0, Some(2)).unwrap()).await.unwrap(), want[..2].join(" "), "{name}");
        }
        for (name, by, bytes) in packed(&rows_of(Some(40_000))) {
            let read = frame_in(&SessionContext::new(), "csv", &[(name, bytes)], &[("compression", by)]).await.unwrap().2;
            let refused = rows(read).await.unwrap_err().to_string();
            // (the header's line, the 40,000 rows before it, and its own)
            assert!(refused.contains("incorrect number of fields for line 40002, expected 2 got") && refused.contains(name), "{refused}");
        }
    }

    /// A compressed JSON file of 4 MB that starts with one object a line is read right where a later object runs over lines, wherever a
    /// piece ends. A row with a key no column has refuses the read, but not a query that has enough rows before it.
    #[tokio::test]
    async fn a_compressed_json_files_objects_may_lie_anyhow_past_its_first() {
        let text_of = |bad: Option<usize>| -> String {
            let row = |i: usize| match i {
                _ if Some(i) == bad => format!("{{\"id\": {i}, \"other\": 1}}\n"),
                _ if i > 5_000 && i % 3 == 0 => format!("{{\n  \"id\": {i},\n  \"text\": \"{{\\\"{i}\"\n}}\n"),
                _ => format!("{{\"id\": {i}, \"text\": \"{}\"}}\n", "p".repeat(60 + i % 50)),
            };
            (0..45_000).map(row).collect()
        };
        let read = async |text: String| {
            assert!(text.len() > 3 * MB);
            let mut gz = flate2::write::GzEncoder::new(vec![], flate2::Compression::fast());
            std::io::Write::write_all(&mut gz, text.as_bytes()).unwrap();
            frame_in(&SessionContext::new(), "json", &[("x.json.gz", gz.finish().unwrap())], &[("compression", "gzip")]).await.unwrap()
        };
        let (names, types, good) = read(text_of(None)).await;
        assert_eq!((names.as_str(), types.as_str()), ("id text", "Int64 Utf8"));
        let want: Vec<String> = (0..45_000).map(|i| if i > 5_000 && i % 3 == 0 { format!("{i},{{\"{i}") } else { format!("{i},{}", "p".repeat(60 + i % 50)) }).collect();
        assert!(rows(good).await.unwrap() == want.join(" "));
        let refused = read(text_of(Some(9_000))).await.2;
        assert_eq!(rows(refused.clone().limit(0, Some(2)).unwrap()).await.unwrap(), want[..2].join(" "));
        assert!(rows(refused).await.unwrap_err().to_string().contains("other"));
    }

    /// A file of 12 MB whose values hold line ends only where no place is looked at is read in ranges, one of which would cut such a value:
    /// it is refused, unless the statement says `newlines_in_values`, and then it is read right. (The range that ends inside a value and
    /// the one that begins there are read at once: either may refuse, and both name the option.) Where a place shows one, it is read right
    /// with no word of it.
    #[tokio::test]
    async fn a_value_past_the_sample_is_refused_unless_the_option_is_given() {
        // (of the places an eighth of the file apart none is about its third, where the first of three ranges ends)
        let file = |over: Range<usize>| {
            let (mut text, mut rows) = (String::from("id,text\n"), 0);
            while text.len() < 12 * MB {
                // (nearly every line there ends inside a value, so a range does)
                text += &if over.contains(&text.len()) { format!("{rows},\"a\n{}b\"\n", "l\n".repeat(40)) } else { format!("{rows},{}\n", "p".repeat(90)) };
                rows += 1;
            }
            (text, rows)
        };
        let (text, rows) = file(37 * MB / 10..43 * MB / 10);
        let refused = format!("{:#}", read_in(3, &text, &[]).await.unwrap_err());
        assert!(refused.contains("newlines_in_values => true"), "{refused}");
        let (seen, all) = file(5 * MB..12 * MB);
        for (text, rows, options) in [(text, rows, vec![("newlines_in_values", "true")]), (seen, all, vec![])] {
            let read = read_in(1, &text, &options).await.unwrap();
            assert_eq!(read.split(' ').count(), rows);
            assert!(read.contains("a\nl\n"));
        }
    }

    /// A file of 12 MB with one `5" pipe` value is read in ranges, and right: a quote in an unquoted value ends no range's record.
    #[tokio::test]
    async fn a_quote_in_an_unquoted_value_is_read_right_in_ranges() {
        let mut text = String::from("id,text\n");
        let mut rows = 0;
        while text.len() < 12 * MB {
            let cell = if rows == 1000 { "5\" pipe".to_string() } else { "p".repeat(90) };
            text += &format!("{rows},{cell}\n");
            rows += 1;
        }
        let read = read_in(4, &text, &[]).await.unwrap();
        assert_eq!(read.split(' ').count(), rows + 1); // (`5" pipe` has a space in it)
        assert!(read.contains("5\" pipe"));
    }
}
