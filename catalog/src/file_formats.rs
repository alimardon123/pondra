//! The registry's file formats section (redesign §6, step 5 piece 15; `designs/redesign/table-file-formats.md`): what a
//! table's data files are written with. Parquet is the one built in (`parquet.rs`); another format (Vortex, Lance) is one
//! more entry, so what writes a table's files (`tier::Encoding`, a page's staged INSERT) and what scans them
//! (`scan::Files`, `read`) names no format's own types. What a plan does inside a format's scan is the format's too: rows
//! read again by their places (`take`: late rows) and filters applied as rows are decoded (`filtering`). Key lookups and
//! the hot tier's reads, and a file's statistics from bytes another engine wrote (`stats`, `copy_blocks`) move behind the
//! entry next (pieces 15b-3 and 15c).

use anyhow::Result;
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::catalog::Session;
use datafusion::datasource::file_format::FileFormat;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::FileScanConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::TaskContext;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::ExecutionPlan;
use futures::future::BoxFuture;
use std::sync::Arc;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::ScalarValue;
use std::collections::BTreeMap;
use std::ops::Range;

pub mod parquet;

/// What a table's indexes ask of its files (`index::built`), by stored column names: `blooms` are the columns a
/// file carries a Bloom filter for, `words` the columns it lists the words of (Parquet writes them: `parquet::word_lists`
/// reads them back; another format writes none, and a file with none is read whole).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Indexed { pub blooms: Vec<String>, pub words: Vec<String> }
#[cfg(feature = "lake")]
pub mod words; // (a text column's word lists, ADR-138: built and read by their own module; zstd comes with `lake`)
#[cfg(feature = "vortex")]
pub mod vortex; // (built with the `vortex` feature only)

/// One file format a table's data files may be kept in.
pub trait TableFileFormat: Sync + std::fmt::Debug {
    /// Its name: the word a table's `file_format` option says, and a file's entry when it isn't the default.
    fn name(&self) -> &'static str;
    /// What a file's name ends in, after its dot.
    fn ending(&self) -> &'static str;
    /// What it is, in one line, as the docs say it (`pondra.file_formats`' `about`).
    fn about(&self) -> &'static str;
    /// A file of rows of `schema`, written as they come. `keys`: the columns a row is looked up by (a format that can
    /// make a lookup cheap, such as Parquet's bloom filters and small row groups, does so for them).
    fn writer(&self, schema: SchemaRef, keys: &[String], indexed: &Indexed) -> Result<Box<dyn TableWriter>>;
    /// What a scan reads files of this format with: DataFusion's format, with the session's options.
    fn reader(&self, state: &dyn Session) -> Arc<dyn FileFormat>;
    /// `file`, to be read for only these of its rows. None: the format can't read rows by their places (a table whose
    /// files have deleted rows, or a scan of a file's part, is refused naming it).
    fn select(&self, file: PartitionedFile, rows: &Rows) -> Option<PartitionedFile>;
    /// Its rows read again by their places, if it can (`Take`). None: a top-N of a wide scan of its files reads every
    /// column as it sorts (`late_rows.rs`).
    fn take(&self) -> Option<&dyn Take> { None }
    /// `scan`, if it is this format's, filtering its rows as it decodes them (a filter's columns first, the others only
    /// for the rows it keeps), when it doesn't already: what a wide scan is read with (`optimize::late`). None: as it is.
    fn filtering(&self, _scan: &DataSourceExec) -> Option<Arc<dyn ExecutionPlan>> { None }
    /// Is at most `most` of the work left of reading `scan`, one that `filtering` gave, where the condition `keys` of its filter (its
    /// `expression_id`: the keys a join tells it) keeps the share `kept` of its rows, lying anywhere? As the pages of its largest file tell,
    /// and a look at some of its rows. false: its format doesn't say.
    fn worth<'a>(&self, _scan: &'a DataSourceExec, _ctx: &'a Arc<TaskContext>, _keys: u64, _kept: f64, _most: f64) -> BoxFuture<'a, bool> { Box::pin(async { false }) }
    /// The pages of `column` (a table's column) in `file`, as the file's own column says them: the rows a scan of `file` reads by its
    /// range, each page's least and greatest value and its NULLs (`best_pages.rs`). None: the format says none, or not for this file.
    fn pages<'a>(&self, _scan: &'a DataSourceExec, _ctx: &'a Arc<TaskContext>, _file: &'a PartitionedFile, _column: &'a str) -> BoxFuture<'a, Option<Pages>> { Box::pin(async { None }) }
    /// `file`, read for only these rows of it (`ranges`: sorted by their start, together `rows`, the file's own, all of its rows
    /// at most once). A selection it has already is intersected. None: the format can't read it so (`pages` says the same).
    fn only(&self, _file: PartitionedFile, _ranges: &[Range<usize>], _rows: usize) -> Option<PartitionedFile> { None }
    /// `column`'s word lists in `file` (a table's column, as `scan` names it): the file's rows in all, and where its segments lie in
    /// the file's bytes, for `word_lists.rs` to read and decode. None: the format has none for it, or none for this file (one read
    /// in part has none: it is read as it is).
    fn words<'a>(&self, _scan: &'a DataSourceExec, _ctx: &'a Arc<TaskContext>, _file: &'a PartitionedFile, _column: &'a str) -> BoxFuture<'a, Option<Listed>> { Box::pin(async { None }) }
    /// Is `filter`, over a scan's rows, one that `filtering` applies in every file, or leaves whole to the plan?
    fn applies(&self, _filter: &Arc<dyn PhysicalExpr>, _schema: &Schema) -> bool { true }
    /// Its files read a block at a time by their own index, if it can (`Blocks`): what a key lookup reads. None: a lookup
    /// can't read its files (`serve.rs`).
    fn blocks(&self) -> Option<&dyn Blocks> { None }
    /// Its files' columns decoded from their bytes one at a time, if it can (`Columns`): what the hot tier keeps in memory.
    /// None: its files aren't kept there (`hot.rs`).
    fn columns(&self) -> Option<&dyn Columns> { None }
    /// Whether a scan of its files gives each row's place in its file (`place`: what a lake's own row ids are read by,
    /// `lake_scan.rs`). false: such a scan of its files is refused, naming it.
    fn numbers(&self) -> bool { false }
    /// Whether a part of one of its files is read by a range of its bytes (`PartitionedFile::range`: Parquet's reader takes
    /// the row groups whose middle falls in it), so one big file is shared out among members by ranges
    /// (`table_formats::splits`). false: its files are read whole.
    fn ranges(&self) -> bool { false }
}

/// How many ranges of one file are asked for at once (`Stored::parts`).
const AT_ONCE: usize = 4;

/// A file's bytes where they are, read by range: a lookup reads only a file's index and the blocks it needs.
pub struct Stored {
    pub store: Arc<dyn datafusion::object_store::ObjectStore>,
    pub path: datafusion::object_store::path::Path,
    pub bytes: u64, // its size
}

impl Stored {
    /// Its bytes in `range` (None: all) in its version `e_tag`, which the answer that brings them names: a file that changed is refused.
    pub async fn part(&self, e_tag: &str, range: Option<Range<u64>>) -> Result<bytes::Bytes> {
        let asked = datafusion::object_store::GetOptions { range: range.map(Into::into), ..Default::default() };
        let found = self.store.get_opts(&self.path, asked).await?;
        let bare = |tag: &str| tag.trim_matches('"').to_string(); // (Azure quotes it in an answer, and not in a listing)
        anyhow::ensure!(found.meta.e_tag.as_deref().map(bare) == Some(bare(e_tag)), "{}: changed since it was listed", self.path);
        Ok(found.bytes().await?)
    }

    /// Those of `ranges` (`part`), each with where it starts, [`AT_ONCE`] asked for side by side.
    pub async fn parts(&self, e_tag: &str, ranges: Vec<Range<u64>>) -> Result<Vec<(u64, bytes::Bytes)>> {
        use futures::{StreamExt, TryStreamExt};
        let asked = ranges.into_iter().map(|r| async move { anyhow::Ok((r.start, self.part(e_tag, Some(r)).await?)) });
        futures::stream::iter(asked).buffer_unordered(AT_ONCE).try_collect().await
    }
}

/// A file read a block at a time by its format's own index (`serve.rs`: a key's newest row, block by block).
pub trait Blocks: Sync + std::fmt::Debug {
    /// `file`'s index: what a lookup keeps of a file, once read (files never change).
    fn index<'a>(&'a self, file: &'a Stored) -> BoxFuture<'a, Result<Arc<dyn BlockIndex>>>;
}

/// A file's blocks, as its index tells them.
pub trait BlockIndex: Send + Sync {
    /// The blocks that may hold `key` in column `column`, in the file's order (a block its index says nothing of: may).
    fn holding(&self, column: &str, key: &ScalarValue) -> Result<Vec<usize>>;
    /// Block `b`'s rows, decoded.
    fn read<'a>(&'a self, file: &'a Stored, b: usize) -> BoxFuture<'a, Result<RecordBatch>>;
    /// About the bytes block `b`'s rows decode to, where the index says (None: it doesn't). A lookup keeps a small block
    /// whole, and of a big one only its key columns, reading the row it finds by its place (`serve::block`). A big block
    /// whose pages `pages_holding` can name is found through them instead: only the pages its keys are in are read.
    fn decoded(&self, _b: usize) -> Option<u64> { None }
    /// Block `b`'s columns `columns` alone, decoded: a lookup's key. Without a way to read some columns: every column.
    fn read_columns<'a>(&'a self, file: &'a Stored, b: usize, _columns: &'a [&'a str]) -> BoxFuture<'a, Result<RecordBatch>> { self.read(file, b) }
    /// Block `b`'s rows, where the index says (None: it doesn't).
    fn rows(&self, _b: usize) -> Option<usize> { None }
    /// Block `b`'s pages `(first_row, rows)` of column `column` that may hold `key`, in order, where the index says (None:
    /// it doesn't, or can't compare this key). Some(empty): no page can hold it. Needs the index `load_pages` loaded.
    fn pages_holding(&self, _b: usize, _column: &str, _key: &ScalarValue) -> Option<Vec<(usize, usize)>> { None }
    /// Block `b`'s columns `columns`, its rows in `pages` (`(first_row, rows)`, in order, none overlapping), in one batch.
    /// Without a way to read only those: the columns read whole, and the rows taken from them.
    fn read_column_rows<'a>(&'a self, file: &'a Stored, b: usize, columns: &'a [&'a str], pages: &'a [(usize, usize)]) -> BoxFuture<'a, Result<RecordBatch>> {
        Box::pin(async move { taken(&self.read_columns(file, b, columns).await?, pages) })
    }
    /// Loads what `pages_holding` and `read_column_rows` read (Parquet: the page index), once. Without one: nothing to load.
    fn load_pages<'a>(&'a self, _file: &'a Stored) -> BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
    /// Whether `load_pages` has nothing left to load (a lookup then needs no place to read from).
    fn pages_loaded(&self) -> bool { true }
    /// The work of a read of `rows` rows lying anywhere that finds them by its columns `by` first, as a share of the work of
    /// unpacking the file whole: those columns, and of the others the pages such rows are in. None: its index doesn't say.
    /// Needs the index `load_pages` loaded.
    fn share_of(&self, _by: &[&str], _rows: usize) -> Option<f64> { None }
    /// The bytes its index holds in memory (`serve::Groups` charges them).
    fn bytes(&self) -> usize { 0 }
    /// Block `b`'s rows at `places` (`(from, rows)`, in order, none overlapping; fewer past its end), every column, in one batch: where
    /// the format can, only what holds them, read together (Parquet: their pages). Without a way to: the block read whole, and the rows
    /// taken from it.
    fn read_rows<'a>(&'a self, file: &'a Stored, b: usize, places: &'a [(usize, usize)]) -> BoxFuture<'a, Result<RecordBatch>> {
        Box::pin(async move { taken(&self.read(file, b).await?, places) })
    }
}

/// `block`'s rows at `places` (`(from, rows)`), in one batch.
fn taken(block: &RecordBatch, places: &[(usize, usize)]) -> Result<RecordBatch> {
    let n = block.num_rows();
    let parts: Vec<RecordBatch> = places.iter().map(|&(from, rows)| block.slice(from.min(n), rows.min(n.saturating_sub(from)))).collect();
    Ok(datafusion::arrow::compute::concat_batches(&block.schema(), &parts)?)
}

/// A file's bytes, as many of them as were read: its size, and the parts there are of it, each with where it starts.
#[derive(Clone)]
pub struct Parts(u64, Vec<(u64, bytes::Bytes)>);

impl From<bytes::Bytes> for Parts {
    fn from(whole: bytes::Bytes) -> Parts { Parts(whole.len() as u64, vec![(0, whole)]) }
}

impl Parts {
    /// Of a file of `size` bytes, its last.
    pub fn tail(size: u64, tail: bytes::Bytes) -> Parts { Parts(size, vec![(size.saturating_sub(tail.len() as u64), tail)]) }

    /// These `more` beside them.
    pub fn add(&mut self, more: Vec<(u64, bytes::Bytes)>) {
        self.1.extend(more);
        self.1.sort_by_key(|p| p.0);
    }

    pub fn size(&self) -> u64 { self.0 }

    /// What is here from `at` on, as far as one part goes. None: nothing.
    pub fn at(&self, at: u64) -> Option<bytes::Bytes> {
        let mut before = self.1[..self.1.partition_point(|p| p.0 <= at)].iter().rev(); // (a file's tail may hold another part)
        before.find(|(start, part)| at - start < part.len() as u64).map(|(start, part)| part.slice((at - start) as usize..))
    }
}

/// A file's columns decoded from its bytes (`hot.rs`: a file's columns kept in memory, decoded one at a time).
pub trait Columns: Sync + std::fmt::Debug {
    /// `file`, whole or its `footer` alone, open for its columns: strings read as views (no copy of their bytes).
    fn open(&self, file: Parts) -> Result<Box<dyn OpenFile>>;
    /// The bytes of `file` that `open` takes, of its version `e_tag`: a file outside the lake may be of any size, and one of its many
    /// columns asked for, whose bytes are read once it is known that there is room for them (`OpenFile::lacks`). Every byte, where the
    /// format says no less.
    fn footer<'a>(&'a self, file: &'a Stored, e_tag: &'a str) -> BoxFuture<'a, Result<Parts>> { Box::pin(async move { Ok(file.part(e_tag, None).await?.into()) }) }
}

/// A file open for its columns.
pub trait OpenFile: Send {
    /// Its columns.
    fn schema(&self) -> SchemaRef;
    /// About the bytes its columns at `columns` (places in `schema`) decode to.
    fn estimate(&self, columns: &[usize]) -> usize;
    /// Its columns at `columns`, in batches of `batch` rows (no columns: only how many rows each batch has).
    fn read(&self, columns: &[usize], batch: usize) -> Result<Box<dyn Iterator<Item = Result<RecordBatch>> + Send>>;
    /// The ranges of its bytes that a `read` of its columns at `columns` takes and that aren't here yet (`add`).
    fn lacks(&self, _columns: &[usize]) -> Vec<Range<u64>> { vec![] }
    /// More of its bytes, each range's with where it starts.
    fn add(&mut self, _more: Vec<(u64, bytes::Bytes)>) {}
    /// From now on only the rows a scan of these byte ranges of it reads (a spread query's share of a big file:
    /// `spmd::deal`), for `estimate` and `read` alike. A format that reads no file by ranges can't.
    fn within(&mut self, _ranges: &[(u64, u64)]) -> Result<()> { anyhow::bail!("this format reads no file by byte ranges") }
}

/// Rows read again by their places: what a top-N of a wide scan reads its rows' other columns with, once it has sorted
/// only its keys and each row's place (`late_rows.rs`).
pub trait Take: Sync + std::fmt::Debug {
    /// `scan`, if it is this format's and its files can be read again at places: its files, and the same scan with no
    /// filter. Each row's place is DataFusion's `file_row_index()`, which its scans give.
    fn again(&self, scan: &DataSourceExec) -> Option<(FileScanConfig, Arc<dyn ExecutionPlan>)>;
    /// `file`, one of `files`', read for only its rows at `rows` (sorted, each once): a scan of that file alone.
    fn at(&self, ctx: Arc<TaskContext>, files: FileScanConfig, file: PartitionedFile, rows: Vec<usize>) -> BoxFuture<'static, datafusion::error::Result<Arc<dyn ExecutionPlan>>>;
}

/// One text column's word lists in a file (`TableFileFormat::words`): the file's rows in all, and the byte ranges of its segments,
/// in order (each one's rows follow the one before it's), and of each one's common words alone (`words::Encoded`).
#[derive(Debug, Clone, PartialEq)]
pub struct Listed {
    pub rows: usize,
    pub segments: Vec<Range<u64>>,
    pub common: Vec<Range<u64>>,
    pub left: Vec<Range<usize>>, // the rows that the scan reads of it: its byte ranges', but the pages its filter's other conditions rule out
}

/// The rows that both `a` and `b`, sorted lists of ranges, have.
pub fn both(a: &[Range<usize>], b: &[Range<usize>]) -> Vec<Range<usize>> {
    let (mut out, mut i, mut j) = (vec![], 0, 0);
    while i < a.len() && j < b.len() {
        let (lo, hi) = (a[i].start.max(b[j].start), a[i].end.min(b[j].end));
        if lo < hi {
            out.push(lo..hi);
        }
        if a[i].end < b[j].end {
            i += 1;
        } else {
            j += 1;
        }
    }
    out
}

/// Every file format this build has.
pub fn all() -> impl Iterator<Item = &'static dyn TableFileFormat> {
    crate::registry::get().find::<FileFormats>().into_iter().flat_map(|f| f.0.iter().copied())
}

/// A run of a file's rows that one column's bounds cover: the rows (counted from the file's first row), the least and greatest
/// value among them (typed NULLs where all are NULL) and how many are NULL.
#[derive(Debug, Clone)]
pub struct Page {
    pub rows: Range<usize>,
    pub min: ScalarValue,
    pub max: ScalarValue,
    pub nulls: usize,
}

/// A file's pages of one column (`TableFileFormat::pages`): the file's rows in all, the blocks a scan reads of it, and the pages of
/// those blocks' rows, in the file's order.
#[derive(Debug, Clone)]
pub struct Pages {
    pub rows: usize,
    pub blocks: usize,
    pub pages: Vec<Page>,
}

/// The rows of a file a scan reads, by their places in it: those its deletes leave, in its range; or those at `only`.
pub struct Rows<'a> {
    pub count: u64,                // the file's rows
    pub gone: &'a [u64],           // its deleted rows' places, sorted
    pub range: Option<(u64, u64)>, // only its rows from .0 to (not including) .1
    pub only: Option<&'a [u64]>,   // only its rows at these places, sorted
}

/// Files of `format` at `paths` (full URLs), as one read, as DataFusion's own `read_parquet` reads Parquet ones: `schema`
/// theirs, or none to take it from the first.
pub async fn read(ctx: &datafusion::prelude::SessionContext, format: &dyn TableFileFormat, paths: Vec<String>, schema: Option<SchemaRef>) -> Result<datafusion::prelude::DataFrame> {
    use datafusion::datasource::listing::{ListingTable, ListingTableConfig};
    anyhow::ensure!(!paths.is_empty(), "no files to read");
    let state = ctx.state();
    let urls = paths.iter().map(|p| crate::scan::listed(p)).collect::<datafusion::error::Result<Vec<_>>>()?;
    let config = ListingTableConfig::new_with_multi_paths(urls).with_listing_options(listing(format, &state));
    let config = match schema {
        Some(s) => config.with_schema(s),
        None => config.infer_schema(&state).await?,
    };
    Ok(ctx.read_table(Arc::new(ListingTable::try_new(config)?))?)
}

/// How a listing of files of `format` reads them: as `read_parquet` reads Parquet ones (`ParquetReadOptions`'s).
pub fn listing(format: &dyn TableFileFormat, state: &dyn Session) -> datafusion::datasource::listing::ListingOptions {
    datafusion::datasource::listing::ListingOptions::new(format.reader(state)).with_file_extension(format!(".{}", format.ending()))
}

/// One file being written.
pub trait TableWriter: Send {
    fn write(&mut self, b: &RecordBatch) -> Result<()>;
    /// `write` of each of `rows` in turn, the file's columns shared out over so many threads: the same file.
    fn write_apart(&mut self, rows: &[RecordBatch], _threads: usize) -> Result<()> { rows.iter().try_for_each(|b| self.write(b)) }
    /// What its columns have under way ended, shared out over so many threads: `finish` then has the footer left. The same file.
    fn end_apart(&mut self, _threads: usize) -> Result<()> { Ok(()) }
    /// Its size so far, encoded (a file is cut by it).
    fn bytes(&self) -> usize;
    /// The file's bytes so far that nothing written later changes, taken out of it once it holds `at_least` of them
    /// (else none): what may go to storage before the file ends (`tier::Encoding::send`), so a big file isn't held whole.
    /// `finish` then gives the rest. A format that holds its bytes until it finishes gives none.
    fn written(&mut self, _at_least: usize) -> Vec<u8> { Vec::new() }
    /// The file's bytes, finished (those `written` didn't give), and what its format kept of its columns.
    fn finish(self: Box<Self>) -> Result<Finished>;
}

/// A finished file.
pub struct Finished {
    pub bytes: Vec<u8>,
    pub stats: Box<dyn FileStats + Send>,
    /// The columns (stored names) whose word lists the file carries: those with at least one segment written.
    pub words: Vec<String>,
}

/// What a file's format kept of its columns, as it wrote them: what the manifest's entry takes (`manifest::Seen`, `DataFile::sizes`, `DataFile::split_offsets`).
pub trait FileStats {
    /// Column `name`'s min and max, when the format kept them exactly for every block that holds a value.
    fn range(&self, schema: &Schema, name: &str) -> Option<(ScalarValue, ScalarValue)>;
    /// Each column of no fixed width, its bytes before compression.
    fn sizes(&self) -> BTreeMap<String, u64>;
    /// Where its row groups start, if a scan is to share it by them (`DataFile::split_offsets`).
    fn split_offsets(&self) -> Vec<u64> { Vec::new() }
}

/// The registry's file formats section.
#[derive(Default)]
pub struct FileFormats(Vec<&'static dyn TableFileFormat>);

impl crate::registry::Section for FileFormats {
    const NAME: &'static str = "file formats";

    /// A format's name and its ending are lower case and no other format's (a file is known by its ending).
    fn check(&self, _: &crate::registry::Registry) -> Result<(), String> {
        let (mut names, mut endings) = (std::collections::HashSet::new(), std::collections::HashSet::new());
        for f in &self.0 {
            if f.name() != f.name().to_ascii_lowercase() || !names.insert(f.name()) {
                return Err(format!("{}: a file format's name is lower case and no other format's", f.name()));
            }
            if f.ending().is_empty() || f.ending() != f.ending().to_ascii_lowercase() || f.ending().contains('.') || !endings.insert(f.ending()) {
                return Err(format!("{}: a file format's ending is lower case, without a dot, and no other format's, not {:?}", f.name(), f.ending()));
            }
        }
        Ok(())
    }
}

impl FileFormats {
    pub fn add(&mut self, f: &'static dyn TableFileFormat) { self.0.push(f) }

    /// Every format this build adds, in the order they were added.
    pub fn all(&self) -> &[&'static dyn TableFileFormat] { &self.0 }
}

/// `pondra.file_formats`' columns: a format's name, its ending and what it is, then what it can do, each named by what a
/// user gets: `late_rows` (`take`), `key_lookups` (`blocks`), `hot_tier` (`columns`), `row_ids` (`numbers`),
/// `split_files` (`ranges`).
pub const COLUMNS: &[(&str, crate::lists::Cell)] = {
    use crate::lists::Cell::{Flag, Text};
    &[("name", Text), ("ending", Text), ("about", Text), ("late_rows", Flag), ("key_lookups", Flag), ("hot_tier", Flag), ("row_ids", Flag), ("split_files", Flag)]
};

/// `pondra.file_formats`' rows: every format the registry has, in the order its extensions added them.
pub fn rows(r: &crate::registry::Registry) -> Vec<serde_json::Value> {
    let formats = r.find::<FileFormats>().into_iter().flat_map(|f| f.all().iter().copied());
    formats
        .map(|f| serde_json::json!({"name": f.name(), "ending": f.ending(), "about": f.about(), "late_rows": f.take().is_some(), "key_lookups": f.blocks().is_some(), "hot_tier": f.columns().is_some(), "row_ids": f.numbers(), "split_files": f.ranges()}))
        .collect()
}

/// The file format `name` names, if this build has it.
pub fn named(name: &str) -> Option<&'static dyn TableFileFormat> {
    crate::registry::get().find::<FileFormats>()?.0.iter().copied().find(|f| f.name() == name)
}

/// The format a table's new files are written in: Parquet, until a table's `file_format` names another (piece 15c-2).
pub fn default() -> &'static dyn TableFileFormat { parquet() }

/// Parquet's entry: the registry's, or the one built in here (a registry without the engine's entries).
pub fn parquet() -> &'static dyn TableFileFormat { named(parquet::PARQUET.name()).unwrap_or(&parquet::PARQUET) }

/// The format file `f` is in, as its entry says (none: Parquet). One this build doesn't have is refused, naming it.
pub fn of(f: &crate::data_file::DataFile) -> Result<&'static dyn TableFileFormat> {
    match f.format.as_str() {
        "" => Ok(parquet()),
        name => named(name).ok_or_else(|| crate::codes::coded("0A000", format!("{}: a file in the {name} format, which this build doesn't have", f.path))),
    }
}

/// The format a table's new files are written in, as its entry says (`TableMeta::file_format`; none: Parquet).
pub fn table(file_format: &str) -> Result<&'static dyn TableFileFormat> {
    match file_format {
        "" => Ok(default()),
        name => chosen(name),
    }
}

/// The format `file_format = '…'` names (any case), refused naming the ones this build has when it has no such format.
pub fn chosen(name: &str) -> Result<&'static dyn TableFileFormat> {
    let name = name.trim().to_lowercase();
    named(&name).ok_or_else(|| crate::codes::coded("0A000", format!("file_format: this build has no {name} format (it has {})", all().map(|f| f.name()).collect::<Vec<_>>().join(", "))))
}

/// What a file's entry says of its format (`DataFile::format`): nothing for Parquet.
pub fn recorded(format: &dyn TableFileFormat) -> String {
    match format.name() == parquet::PARQUET.name() {
        true => String::new(),
        false => format.name().to_string(),
    }
}

/// The column of each row's place in its file, under `name`: a scan's virtual column, last (`Files::row`), which an entry
/// that `numbers` its rows fills. It is marked as Parquet's row number, the one mark DataFusion's readers know.
pub fn place(name: &str) -> datafusion::arrow::datatypes::FieldRef {
    Arc::new(datafusion::arrow::datatypes::Field::new(name, datafusion::arrow::datatypes::DataType::Int64, false).with_extension_type(datafusion::parquet::arrow::RowNumber))
}

/// Whether other engines read `f` when a table is published (Delta, Iceberg): a file in Parquet, the one format both
/// name and every reader reads. A table's file_format refuses publishing (`outside::refused`); this holds out the files a
/// table kept from before its format changed back to Parquet: its publish fails, naming one, while it has any.
pub fn published(f: &crate::data_file::DataFile) -> Result<()> {
    match f.format.is_empty() {
        true => Ok(()),
        false => Err(anyhow::anyhow!("{}: a file in the {} format, which other engines don't read: the table publishes again once its files are all Parquet", f.path, f.format)),
    }
}

/// `files` by their formats, in the order each format is first met (one group for a table whose files share one).
pub fn by_format<'a>(files: impl IntoIterator<Item = &'a crate::data_file::DataFile>) -> Result<Vec<(&'static dyn TableFileFormat, Vec<&'a crate::data_file::DataFile>)>> {
    grouped(files, |f| of(f))
}

/// `items` by the format `format_of` gives each, in the order each format is first met: the one grouping of every scan of
/// a table's files, entries or planned ones.
pub fn grouped<T, E>(items: impl IntoIterator<Item = T>, format_of: impl Fn(&T) -> std::result::Result<&'static dyn TableFileFormat, E>) -> std::result::Result<Vec<(&'static dyn TableFileFormat, Vec<T>)>, E> {
    let mut out: Vec<(&'static dyn TableFileFormat, Vec<T>)> = vec![];
    for item in items {
        let format = format_of(&item)?;
        match out.iter_mut().find(|(g, _)| g.name() == format.name()) {
            Some((_, group)) => group.push(item),
            None => out.push((format, vec![item])),
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Int64Array};
    use datafusion::arrow::datatypes::{DataType, Field};
    use std::sync::Arc;

    /// A file's entry names its format only when it isn't Parquet; one this build lacks is refused, naming it, as a feature
    /// it doesn't support (0A000: so CHECKPOINT passes over its table, `App::checkpoint`); files are
    /// grouped by their formats in the order each is first met.
    #[test]
    fn a_files_format_is_its_entrys() {
        let file = |path: &str, format: &str| crate::data_file::DataFile { path: path.into(), format: format.into(), ..Default::default() };
        let (a, b, c) = (file("a", ""), file("b", "lance"), file("c", ""));
        assert_eq!(of(&a).unwrap().name(), "parquet");
        assert_eq!(recorded(of(&a).unwrap()), "", "Parquet goes unsaid");
        let err = of(&b).err().expect("no lance here");
        assert!(err.to_string().contains("b: a file in the lance format"), "{err}");
        assert_eq!(crate::codes::of(&err), "0A000", "feature_not_supported, not an internal error");
        assert_eq!(crate::codes::of(&chosen("Lance").err().expect("no lance here")), "0A000");
        let groups = by_format([&a, &c]).unwrap();
        assert_eq!(groups.iter().map(|(f, g)| (f.name(), g.iter().map(|f| f.path.as_str()).collect::<Vec<_>>())).collect::<Vec<_>>(), [("parquet", vec!["a", "c"])]);
        assert!(by_format([&a, &b]).is_err());
        assert!(!serde_json::to_string(&a).unwrap().contains("format"), "an entry written as before");
        assert!(published(&a).is_ok());
        let held = published(&b).err().expect("held out of a publish").to_string();
        assert!(held.contains("b: a file in the lance format, which other engines don't read"), "{held}");
    }

    /// Parquet under another name: a second format, for a table whose files are in two.
    #[derive(Debug)]
    struct Renamed;

    impl TableFileFormat for Renamed {
        fn name(&self) -> &'static str { "renamed" }
        fn ending(&self) -> &'static str { "renamed" }
        fn about(&self) -> &'static str { "renamed" }
        fn writer(&self, schema: SchemaRef, keys: &[String], indexed: &Indexed) -> Result<Box<dyn TableWriter>> { parquet::PARQUET.writer(schema, keys, indexed) }
        fn reader(&self, state: &dyn Session) -> Arc<dyn FileFormat> { parquet::PARQUET.reader(state) }
        fn select(&self, _: PartitionedFile, _: &Rows) -> Option<PartitionedFile> { None }
    }

    /// A scan of files in two formats is one scan of each format's, side by side, with every file's rows; a file's rows
    /// read by their places in a format that can't is refused, naming it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_scan_of_two_formats_reads_each_by_its_own() {
        let dir = std::env::temp_dir().join(format!("pondra-two-formats-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("i", DataType::Int64, true)]));
        let file = |from: i64, format: &'static dyn TableFileFormat, deleted: Option<Vec<u64>>| {
            let mut w = format.writer(schema.clone(), &[], &Indexed::default()).unwrap();
            w.write(&RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from_iter_values(from..from + 10))]).unwrap()).unwrap();
            let path = dir.join(format!("{from}.{}", format.ending()));
            std::fs::write(&path, w.finish().unwrap().bytes).unwrap();
            let key = path.to_str().unwrap().trim_start_matches('/').to_string();
            let stats = Arc::new(datafusion::common::Statistics::new_unknown(&schema));
            crate::scan::File { key, size: std::fs::metadata(&path).unwrap().len(), rows: 10, partition: vec![], deleted: deleted.map(Arc::new), range: None, only: None, bytes: None, stats, modified: None, format, groups: vec![], words: vec![] }
        };
        let files_of = |files| crate::scan::Files { store: datafusion::execution::object_store::ObjectStoreUrl::local_filesystem(), file_schema: schema.clone(), partition: vec![], files, adapter: None, row: None };
        let ctx = datafusion::prelude::SessionContext::new();
        let two = ctx.read_table(Arc::new(files_of(vec![file(0, &parquet::PARQUET, None), file(10, &Renamed, None), file(20, &parquet::PARQUET, Some(vec![0, 1]))]))).unwrap();
        let plan = datafusion::physical_plan::displayable(two.clone().create_physical_plan().await.unwrap().as_ref()).indent(true).to_string();
        assert!(plan.contains("UnionExec") && plan.matches("DataSourceExec").count() == 2, "{plan}");
        assert_eq!(two.count().await.unwrap(), 28, "every file's rows but the two deleted");
        let refused = ctx.read_table(Arc::new(files_of(vec![file(30, &Renamed, Some(vec![3]))]))).unwrap().count().await.err().expect("refused").to_string();
        assert!(refused.contains("which this build's renamed can't"), "{refused}");
        // (each row's place in its file, as a row id reads it: from a format that numbers its rows; refused, naming the
        // format, from one that doesn't, but only when the scan reads it)
        use datafusion::arrow::array::AsArray;
        let placed = |files| ctx.read_table(Arc::new(crate::scan::Files { row: Some(place("__row")), ..files_of(files) })).unwrap();
        let rows = placed(vec![file(40, &parquet::PARQUET, Some(vec![2]))]).collect().await.unwrap();
        let at: Vec<i64> = rows.iter().flat_map(|b| b.column(1).as_primitive::<datafusion::arrow::datatypes::Int64Type>().values().to_vec()).collect();
        assert_eq!(at, [0, 1, 3, 4, 5, 6, 7, 8, 9], "each row's place, the deleted one's skipped");
        let refused = placed(vec![file(50, &Renamed, None)]).collect().await.err().expect("refused").to_string();
        assert!(refused.contains("each row's place in its file is read (a row id), which this build's renamed can't give"), "{refused}");
        assert_eq!(placed(vec![file(60, &Renamed, None)]).count().await.unwrap(), 10, "a scan that doesn't read the places reads it");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// Files are read through the entry as `read_parquet` read them: their schema given, or taken from the first.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn files_are_read_through_the_entry() {
        let dir = std::env::temp_dir().join(format!("pondra-file-formats-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let (f, schema) = (default(), Arc::new(Schema::new(vec![Field::new("i", DataType::Int64, true)])));
        let mut paths = vec![];
        for from in [0i64, 10] {
            let mut w = f.writer(schema.clone(), &[], &Indexed::default()).unwrap();
            w.write(&RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from_iter_values(from..from + 10))]).unwrap()).unwrap();
            let path = dir.join(format!("{from}.{}", f.ending()));
            std::fs::write(&path, w.finish().unwrap().bytes).unwrap();
            paths.push(path.to_str().unwrap().to_string());
        }
        let ctx = datafusion::prelude::SessionContext::new();
        for given in [None, Some(schema.clone())] {
            assert_eq!(read(&ctx, f, paths.clone(), given).await.unwrap().count().await.unwrap(), 20);
        }
        // (the listing takes the session's settings when it scans: its files split by target_partitions, their stats kept)
        let two = datafusion::prelude::SessionContext::new_with_config(datafusion::prelude::SessionConfig::new().with_target_partitions(2).with_collect_statistics(true));
        let plan = read(&two, f, paths.clone(), Some(schema.clone())).await.unwrap().create_physical_plan().await.unwrap();
        assert_eq!(datafusion::physical_plan::ExecutionPlanProperties::output_partitioning(&plan).partition_count(), 2);
        let stats = datafusion::physical_plan::StatisticsContext::new().compute(plan.as_ref(), &datafusion::physical_plan::StatisticsArgs::new()).unwrap();
        assert_eq!(stats.num_rows, datafusion::common::stats::Precision::Exact(20));
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
