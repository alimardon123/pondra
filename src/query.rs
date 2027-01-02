//! Hot + cold reads: every table = its Parquet files ∪ the log segments after them.
//! Reading the table meta first and the tail second gives one consistent snapshot:
//! the files cover segments <= `tiered`, the tail covers everything after.
//! Upsert tables (with a key) keep only the latest row per key; merge tables combine the rows
//! of each key (sum, min, max).
use crate::log_rows::{bounds_of, Lazy, LogRows, Ranges};
use crate::store::*;
use anyhow::{bail, Context, Result};
use datafusion::arrow::array::{ArrayRef, StringArray, UInt64Array};
use datafusion::logical_expr::Expr;
use datafusion::arrow::compute::BatchCoalescer;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::datasource::{MemTable, TableProvider};
use datafusion::prelude::*;
use datafusion::common::utils::memory::RecordBatchMemoryCounter;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation, PeakRecordingPool};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::execution::{SessionState, TaskContext};
use datafusion::physical_plan::{stream::RecordBatchStreamAdapter, ExecutionPlan};
use futures::{stream::BoxStream, StreamExt, TryStreamExt};
use std::sync::Arc;

/// A table's columns as queries read them: `answer::read_schema_of` (strings as views, and why), of
/// owned pairs. A table's own: `TableMeta::read_schema`.
pub fn read_schema(columns: &[(String, String)]) -> Result<SchemaRef> { crate::answer::read_schema_of(columns.iter().map(|(n, t)| (n.as_str(), t.as_str()))) }

pub use crate::rules::fit::{conform, strict};

/// A query's rows as `s`'s columns, by position, cast to its types: a view's or a task's output
/// into its table (strings a query reads from files are views; the table holds plain ones; text into a column `s`
/// marks as an INET is read as one: `rules::fit::strict_to`).
pub fn cast_as(b: &RecordBatch, s: &SchemaRef) -> Result<RecordBatch> {
    // (a keyed table made in SQL has a `_deleted` column last, which a query's rows leave out)
    let marker = s.fields().last().is_some_and(|f| f.name() == "_deleted") && b.num_columns() + 1 == s.fields().len();
    anyhow::ensure!(b.num_columns() == s.fields().len() || marker, "{} columns for a table of {}", b.num_columns(), s.fields().len());
    let mut columns = b.columns().iter().zip(s.fields()).map(|(c, f)| crate::rules::fit::strict_to(c, f)).collect::<Result<Vec<_>>>()?;
    if marker {
        columns.push(datafusion::arrow::array::new_null_array(&DataType::Boolean, b.num_rows()));
    }
    let options = datafusion::arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(b.num_rows()));
    Ok(RecordBatch::try_new_with_options(s.clone(), columns, &options)?)
}

/// Rows of `table` from committed segments in (after, upto], file commits' too (what the log's
/// readers see: tasks, `/watch`, watermarks); `None` = up to the latest; under the names SQL
/// knows their columns by (ADR-022: `tail_of` gives them as stored).
/// With `ord`, each row gets `_ord` (`log::ord`: its segment, then its position), so later versions sort last.
pub async fn tail(lake: &Lake, table: &str, after: u64, upto: Option<u64>, ord: bool) -> Result<Vec<RecordBatch>> {
    let rows = tail_of(lake, table, after, upto, ord, false, true).await?;
    logical(lake.cat.meta(&table_key(table)).await?.as_deref(), rows)
}

/// `tail`'s rows in (after, upto], when all of them are in the log: None where a file commit (a bulk write's) put some there, whose
/// files aren't read.
pub(crate) async fn tail_unfiled(lake: &Lake, table: &str, after: u64, upto: u64) -> Result<Option<Vec<RecordBatch>>> {
    let meta = lake.cat.meta(&table_key(table)).await?;
    let listed = listed(lake, table, meta.as_deref(), after, Some(upto), true).await?;
    if listed.segs.iter().any(|(_, seg)| seg.files.contains_key(table)) {
        return Ok(None);
    }
    let rows = segments_read(lake, table, &listed, false, false, false, false, None).await?.into_iter().flat_map(|(_, rows)| rows).collect();
    logical(meta.as_deref(), rows).map(Some)
}

/// `rows` of table `m` under the names SQL knows their columns by.
fn logical(m: Option<&TableMeta>, rows: Vec<RecordBatch>) -> Result<Vec<RecordBatch>> {
    match m {
        Some(m) if m.mapped() => rows.iter().map(|b| m.to_logical(b)).collect(),
        _ => Ok(rows),
    }
}

/// `tail`, with the system columns (`sys.rs`) when `sys`: each row's commit, and its `_row_id`.
/// `filed`: file commits' rows too (`Segment::files`), as the log's readers take them; queries
/// and tiering don't (those files are the table's already).
pub async fn tail_of(lake: &Lake, table: &str, after: u64, upto: Option<u64>, ord: bool, sys: bool, filed: bool) -> Result<Vec<RecordBatch>> {
    Ok(tail_segments(lake, table, after, upto, ord, sys, filed, false).await?.0.into_iter().flat_map(|(_, rows)| rows).collect())
}

/// The log's bytes `tail_stream` reads ahead of the rows it gives, about; and the most it reads in one request: a million line
/// items are 45 MB of a segment, and a fold of them held two such.
const READ_AHEAD: u64 = 16 << 20;
const ONE_READ: u64 = if cfg!(test) { 256 << 10 } else { 8 << 20 };

/// The rows of a batch `tail_stream` makes of small commits' ones.
const JOINED: usize = 8192;

/// What `tail_stream` reads next: a segment's rows (`Lake::logged`), or a piece of a part of it, the part's first or not.
enum Came {
    Rows(crate::store::Logged),
    Piece(bytes::Bytes, bool),
}

/// `tail_stream`, half way: what it reads, in the log's order, and the slices of the rows or of the part it is at.
struct Reading<'a> {
    read: BoxStream<'a, Result<(u64, u64, Came)>>, // (its segment's number and time)
    rows: Box<dyn Iterator<Item = Result<RecordBatch>> + Send>,
    part: crate::log::PartReader,
    of: (u64, u64),
    at: u64, // the segment's rows given so far
    bytes: usize, // all it reads
}

impl Reading<'_> {
    /// The next slice, with its rows' system columns.
    async fn next(&mut self) -> Result<Option<RecordBatch>> {
        loop {
            let slice = crate::machine::own_work(self.bytes, || {
                let Some(b) = self.rows.next().or_else(|| self.part.next().transpose()).transpose()? else { return Ok(None) };
                let at = self.at;
                self.at += b.num_rows() as u64;
                crate::sys::derive(&b, self.of.0, at, self.of.1).map(Some)
            })?;
            if slice.is_some() {
                return Ok(slice);
            }
            let Some((n, ts_ms, read)) = self.read.try_next().await? else { return self.part.end().map(|_| None) };
            if n != self.of.0 {
                (self.of, self.at) = ((n, ts_ms), 0);
            }
            match read {
                Came::Rows(rows) => self.rows = rows.slices(),
                Came::Piece(bytes, first) => self.part.push(bytes, first)?,
            }
        }
    }
}

/// The rows `tail_of` gives with their system columns, a slice at a time: what a fold writes as it reads. It holds the bytes it
/// reads ahead (`READ_AHEAD`, two reads at least) and one slice's rows, never the range's: four million line items are 700 MB.
/// Small commits' rows come `JOINED` at a time, as each batch costs its writer the same, however few its rows. The queries' tail
/// keeps none of them, as the fold's commit lets the range go.
pub(crate) async fn tail_stream<'a>(lake: &'a Lake, table: &'a str, after: u64, upto: u64) -> Result<BoxStream<'a, datafusion::error::Result<RecordBatch>>> {
    let meta = lake.cat.meta(&table_key(table)).await?.with_context(|| format!("no table {table}"))?;
    let Listed { segs, .. } = listed(lake, table, Some(&meta), after, Some(upto), false).await?;
    let schema = crate::sys::with_sys(&meta).reading().schema()?;
    let (mut reads, mut all) = (vec![], 0); // (a segment whole, or a piece of it, and whether that is its part's first)
    for (n, seg) in segs {
        let parts = seg.parts.get(table).cloned().unwrap_or_default();
        let bytes: u64 = parts.iter().map(|p| p.1).sum();
        all += bytes;
        if bytes <= ONE_READ || seg.path.is_empty() || lake.at_hand(n, table) {
            reads.push((n, seg, None));
            continue;
        }
        for (off, len, _) in parts {
            reads.extend((off..off + len).step_by(ONE_READ as usize).map(|from| (n, seg.clone(), Some((from..(from + ONE_READ).min(off + len), from == off)))));
        }
    }
    let ahead = (READ_AHEAD * reads.len() as u64 / all.max(1)).clamp(2, 32) as usize;
    let read = futures::stream::iter(reads).map(move |(n, seg, piece)| async move {
        let read = match piece {
            None => Came::Rows(lake.logged(n, &seg, table).await?),
            Some((range, first)) => Came::Piece(lake.object_piece(&seg.path, range).await?, first),
        };
        anyhow::Ok((n, seg.ts_ms, read))
    });
    let reading = Reading { read: read.buffered(ahead).boxed(), rows: Box::new(std::iter::empty()), part: Default::default(), of: (0, 0), at: 0, bytes: all as usize };
    let rows = futures::stream::try_unfold(reading, |mut r| async move { anyhow::Ok(r.next().await?.map(|b| (b, r))) });
    let mut few = BatchCoalescer::new(schema.clone(), JOINED).with_biggest_coalesce_batch_size(Some(JOINED / 4));
    let joined = rows.map_ok(Some).chain(futures::stream::once(async { Ok(None) })).map(move |b| {
        match b? {
            Some(b) => few.push_batch(conform(&b, &schema)?)?,
            None => few.finish_buffered_batch()?,
        }
        anyhow::Ok(futures::stream::iter(std::iter::from_fn(|| few.next_completed_batch()).collect::<Vec<_>>()).map(anyhow::Ok))
    });
    Ok(joined.try_flatten().map_err(|e| datafusion::error::DataFusionError::External(e.into())).boxed())
}

/// `tail_of` with the system columns, as the change feed reads them, and with `by` who made each row (`WHO`): a
/// log row's is its segment's author of its part, a file commit's row is its `Filed::by`.
pub(crate) async fn tail_by(lake: &Lake, table: &str, after: u64, upto: Option<u64>, filed: bool, by: bool) -> Result<Vec<RecordBatch>> {
    Ok(tail_segments(lake, table, after, upto, false, true, filed, by).await?.0.into_iter().flat_map(|(_, rows)| rows).collect())
}

/// `tail_by` of `meta`'s table in (after, upto], with who made each row, in `only`'s columns alone (its own by their stored
/// names, and system ones): what a view's changes read of its log (`view_changes`).
pub(crate) async fn tail_in(lake: &Lake, table: &str, meta: &TableMeta, (after, upto): (u64, u64), only: &SchemaRef) -> Result<Vec<RecordBatch>> {
    let listed = listed(lake, table, Some(meta), after, Some(upto), true).await?;
    Ok(segments_read(lake, table, &listed, false, true, true, true, Some(only)).await?.into_iter().flat_map(|(_, rows)| rows).collect())
}

/// `b` with one more column at its end: `c`, one value a row.
fn with_column(b: &RecordBatch, f: Field, c: ArrayRef) -> Result<RecordBatch> {
    let mut fields = b.schema().fields().to_vec();
    fields.push(Arc::new(f));
    let mut cols = b.columns().to_vec();
    cols.push(c);
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), cols)?)
}

/// The change feed's `_changed_by` as `name`: a nullable string, the user whose statement made the row's change (NULL: none said).
pub(crate) fn changed_by_field(name: &str) -> Field { Field::new(name, DataType::Utf8, true) }

/// The name `_changed_by` goes by beside a table's rows under their stored names, one no stored column has: a table's own
/// `_changed_by`, renamed or dropped since, keeps that name there.
pub(crate) const WHO: &str = "\u{1}changed_by";

/// `b` with who changed each row at its end (`WHO`): each row's user, `None` where none said.
pub(crate) fn with_changed_by<'a>(b: &RecordBatch, users: impl IntoIterator<Item = Option<&'a str>>) -> Result<RecordBatch> {
    let users: StringArray = users.into_iter().collect();
    with_column(b, changed_by_field(WHO), Arc::new(users))
}

/// `tail_of`'s rows a segment at a time, and the newest segment the scan saw, of any table: the
/// view held every segment up to it (commits number them in order), and of those it skipped none
/// names the table (`Catalog::segments_naming`).
/// (Boxed where it is made, step 16: one copy of its body in the program, not one in each codegen unit that awaits it.)
#[allow(clippy::too_many_arguments)]
fn tail_segments<'a>(lake: &'a Lake, table: &'a str, after: u64, upto: Option<u64>, ord: bool, sys: bool, filed: bool, by: bool) -> futures::future::BoxFuture<'a, Result<(Vec<(u64, Vec<RecordBatch>)>, u64)>> {
    Box::pin(tail_segments_body(lake, table, after, upto, ord, sys, filed, by))
}

/// `tail_segments`' body, as its box polls it.
#[allow(clippy::too_many_arguments)]
async fn tail_segments_body(lake: &Lake, table: &str, after: u64, upto: Option<u64>, ord: bool, sys: bool, filed: bool, by: bool) -> Result<(Vec<(u64, Vec<RecordBatch>)>, u64)> {
    let meta = lake.cat.meta(&table_key(table)).await?;
    let listed = listed(lake, table, meta.as_deref(), after, upto, filed).await?;
    Ok((segments_read(lake, table, &listed, ord, sys, filed, by, None).await?, listed.seen))
}

/// The log's segments with rows of a table, before any row is read: by number, oldest first, the newest segment the look
/// saw (`tail_segments`), and the entry they are read as.
struct Listed<'a> {
    segs: Vec<(u64, Arc<crate::store::Segment>)>,
    seen: u64,
    meta: Option<&'a TableMeta>,
}

impl Listed<'_> {
    /// The least memory its log rows of `table` take in `s`'s columns, a string or a list its place (16 bytes) alone; or
    /// `a_row` bytes each, where they were found to take more (`Tail::a_row`).
    fn bytes(&self, table: &str, s: &Schema, a_row: usize) -> usize {
        let rows: u64 = self.segs.iter().filter_map(|(_, seg)| seg.parts.get(table)).flatten().map(|p| p.2).sum();
        let width = |f: &Arc<Field>| match f.data_type() { DataType::Boolean => 0, t => t.primitive_width().unwrap_or(16) };
        rows as usize * s.fields().iter().map(width).sum::<usize>().max(a_row)
    }
}

/// `table`'s segments after `after` up to `upto`, the ones of its file commits too with `filed`. `meta`: the entry its reader has of it,
/// never one looked up here, as the name may be another table's by now (`stands`).
async fn listed<'a>(lake: &Lake, table: &str, meta: Option<&'a TableMeta>, after: u64, upto: Option<u64>, filed: bool) -> Result<Listed<'a>> {
    let end = upto.map_or("s0".to_string(), |u| seg_key(u + 1)); // "s0" sorts right after every "s/…"
    let after = after.max(meta.map_or(0, |m| m.begins())); // (the log before it was made is another table's)
    let (mut segs, mut seen) = (vec![], after);
    for (key, seg) in lake.cat.segments_naming(table, after, &end).await? {
        let n = key[2..].parse::<u64>()?;
        seen = seen.max(n);
        if seg.parts.contains_key(table) || (filed && seg.files.contains_key(table)) {
            segs.push((n, seg));
        }
    }
    Ok(Listed { segs, seen, meta })
}

/// The rows of `listed`'s segments, each one's in the order of the log (`tail_segments`). With `only`, in its columns alone.
#[allow(clippy::too_many_arguments)]
async fn segments_read(lake: &Lake, table: &str, listed: &Listed<'_>, ord: bool, sys: bool, filed: bool, by: bool, only: Option<&SchemaRef>) -> Result<Vec<(u64, Vec<RecordBatch>)>> {
    let segs = &listed.segs;
    let logged = lake.segments_rows(&segs.iter().map(|(n, seg)| (*n, seg.as_ref())).collect::<Vec<_>>(), table, only).await?;
    let mut fetched: Vec<Vec<(RecordBatch, bool)>> = logged.iter().map(|rows| rows.iter().map(|b| (b.clone(), true)).collect()).collect();
    if filed {
        // (many at once, as each may be a round trip to the bucket; a file commit's rows come with their system columns, where
        // the log's get theirs from their segment)
        let files: Vec<_> = segs.iter().map(|(_, seg)| filed_rows(lake, seg, table, false, 0, u64::MAX)).collect();
        let files: Vec<Vec<RecordBatch>> = futures::stream::iter(files).buffered(32).try_collect().await?;
        fetched.iter_mut().zip(files).for_each(|(rows, more)| rows.extend(more.into_iter().map(|b| (b, false))));
    }
    // (a merge table's markers too: `TableMeta::reading`)
    let target = match (only, listed.meta) {
        (Some(only), _) => Some(only.clone()),
        (None, Some(m)) if sys => Some(crate::sys::with_sys(m).reading().schema()?),
        (None, Some(m)) => Some(m.reading().schema()?),
        (None, None) => None,
    };
    let mut out = vec![];
    for ((n, seg), rows) in segs.iter().zip(fetched) {
        let (n, mut pos, mut mine) = (*n, 0u64, vec![]);
        // (where each of the table's parts ends, its rows counted as they lie: a log row's author is its part's, `_changed_by`)
        let ends: Vec<u64> = match by {
            true => seg.parts.get(table).map_or(vec![], |p| p.iter().scan(0u64, |sum, x| { *sum += x.2; Some(*sum) }).collect()),
            false => vec![],
        };
        for (b, logged) in rows.iter() {
            let mut b = match &target {
                Some(s) if sys && *logged => conform(&crate::sys::derive(b, n, pos, seg.ts_ms)?, s)?,
                Some(s) => conform(b, s)?,
                None => b.clone(),
            };
            let at = pos;
            pos += b.num_rows() as u64;
            if ord {
                let ords: ArrayRef = Arc::new(UInt64Array::from_iter_values((at..pos).map(|p| crate::log::ord(n, p))));
                b = with_column(&b, Field::new("_ord", DataType::UInt64, false), ords)?;
            }
            if by {
                // (row by row: a batch the tail cache holds may span parts, and so authors)
                fn user(a: Option<&crate::log::By>) -> Option<&str> { a.map(|a| a.user.as_str()) }
                b = match *logged {
                    true => with_changed_by(&b, (at..pos).map(|p| user(seg.author(table, ends.partition_point(|&e| e <= p)))))?,
                    false => with_changed_by(&b, std::iter::repeat(user(seg.filed_by(table))).take(b.num_rows()))?,
                };
            }
            mine.push(b);
        }
        out.push((n, mine));
    }
    Ok(out)
}

/// A table's log tail as its queries read it (`sources`): conformed to its read schema, in
/// batches of up to 8,192 rows, kept from one query to the next and extended by the segments
/// committed since. Each query had conformed every segment's rows again (its strings copied into
/// views) and planned and run a batch a segment: hundreds of small ones while rows stream in,
/// which made dashboards three times as costly while writes landed.
#[derive(Clone, Default)]
pub struct Tail {
    of: (u64, Form),         // the table's `tiered` mark, and the flags and fields it was read with
    through: u64,            // every segment up to here is in it
    /// Its batches share one schema `Arc`, the first kept batch's, so a scan can compare them by pointer.
    rows: Vec<RecordBatch>,
    bounds: Vec<Lazy>, // (one a batch of `rows`, in their order)
    ranges: Arc<Ranges>, // (its columns', over all of `rows`)
    ends: Vec<(u64, usize)>, // each segment with rows of the table, and the rows up to its end
    replaced: Arc<crate::newest::Replaced>, // (of a keyed table's: which rows a later one of their key replaced, once asked)
    /// The rows of a tail read by column (`only`) that fill a batch or more, held small (`hot::Piece`), oldest first.
    pieces: Vec<Span>,
    bytes: usize,
    a_row: usize, // what a row of the table was found to take whole, by a read that had no room for them (`narrow`); else 0
}

/// The rows of a tail read by column that fill a batch or more, held small (`hot::Piece`): those of the segments `first` to
/// `last`. A tail's pieces are in order, and its `rows` are all newer.
#[derive(Clone)]
struct Span {
    first: u64,
    last: u64,
    rows: crate::hot::Piece,
}

/// The flags (keyed, system columns) and the fields a tail was read with, compared field by field, never printed: a
/// field's metadata is a map, which prints its entries in an order of its own in each copy, so a printed form told one
/// read schema (a JSON column's, two entries) as two, and a table's queries rebuilt its tail every other time (12-19).
type Form = (bool, bool, datafusion::arrow::datatypes::Fields);

const TAILS: usize = crate::store::TAIL_BYTES; // tails kept, per node
const TAIL_BATCH: usize = 8192;
const TAIL_SMALL: usize = 64; // small batches at a tail's end that become one (`Tail::add`)
const PIECE: usize = 1 << 16; // rows a piece of a tail read by column takes before it is closed at a segment's end

impl Tail {
    /// Its rows up to segment `u`: a prefix (a slice of a query as of an older commit), with each whole batch's lazy bounds.
    fn upto_bounded(&self, u: u64) -> (Vec<RecordBatch>, Vec<Option<Lazy>>) {
        let mut left = self.ends.iter().take_while(|(n, _)| *n <= u).last().map_or(0, |e| e.1);
        let mut out = vec![];
        for (i, b) in self.rows.iter().enumerate() {
            if left == 0 {
                break;
            }
            let k = left.min(b.num_rows());
            out.push(if k == b.num_rows() { (b.clone(), self.bounds.get(i).cloned()) } else { (b.slice(0, k), None) });
            left -= k;
        }
        out.into_iter().unzip()
    }

    /// Of its first `upto` rows, which are the newest of their `key`, some columns' places, and their keys (`newest::Replaced`).
    pub(crate) fn newest(&self, key: &[usize], upto: usize) -> Result<(datafusion::arrow::buffer::BooleanBuffer, crate::left_out::KeySet)> {
        self.replaced.newest(&self.rows, self.ends.last().map_or(0, |e| e.1), key, upto)
    }

    /// Column `i`'s least and greatest value in its rows (`log_rows::Ranges`).
    pub(crate) fn range(&self, i: usize) -> Option<(datafusion::common::ScalarValue, datafusion::common::ScalarValue)> { self.ranges.of(i, &self.rows, &self.bounds) }

    /// Its rows of segments (`after`, `u`] (`kept_tail`).
    fn between(&self, after: u64, u: u64) -> Vec<RecordBatch> {
        let upto = |m: u64| self.ends.iter().take_while(|(n, _)| *n <= m).last().map_or(0, |e| e.1);
        let (mut skip, mut left) = (upto(after), upto(u).saturating_sub(upto(after)));
        let mut out = vec![];
        for b in &self.rows {
            if left == 0 {
                break;
            }
            if skip >= b.num_rows() {
                skip -= b.num_rows();
                continue;
            }
            let k = left.min(b.num_rows() - skip);
            out.push(b.slice(skip, k));
            (skip, left) = (0, left - k);
        }
        out
    }

    fn add(&mut self, segs: Vec<(u64, Vec<RecordBatch>)>, s: &SchemaRef) -> Result<()> {
        let schema = self.rows.first().map_or_else(|| s.clone(), |b| b.schema());
        let (mut new, mut total) = (vec![], self.ends.last().map_or(0, |e| e.1));
        for (n, batches) in segs {
            let before = total;
            for b in batches.iter().filter(|b| b.num_rows() > 0) {
                total += b.num_rows();
                let b = conform(b, &schema)?;
                new.push(if Arc::ptr_eq(b.schema_ref(), &schema) { b } else { b.with_schema(schema.clone())? });
            }
            if total > before {
                self.ends.push((n, total));
            }
        }
        self.bytes += new.iter().map(|b| b.get_array_memory_size()).sum::<usize>();
        self.bytes += if self.of.1.0 { new.iter().map(|b| b.num_rows()).sum::<usize>() * crate::newest::Replaced::BYTES } else { 0 };
        let mut same = self.rows.len(); // (batches kept as they are, with their bounds)
        self.rows.extend(new);
        // The small batches at the end become one once they would fill it, or are many: a query a segment copies nothing, and
        // the batches stay few (commits of a row each left up to 8,191, and a read of them all took 1 µs and more a batch).
        let small = self.rows.iter().rev().take_while(|b| b.num_rows() < TAIL_BATCH).count();
        let rows: usize = self.rows[self.rows.len() - small..].iter().map(|b| b.num_rows()).sum();
        if small > 1 && (rows >= TAIL_BATCH || small >= TAIL_SMALL) {
            let tail = self.rows.split_off(self.rows.len() - small);
            same = same.min(self.rows.len());
            let all = datafusion::arrow::compute::concat_batches(&schema, &tail)?;
            self.bytes += all.get_array_memory_size();
            self.bytes = self.bytes.saturating_sub(tail.iter().map(|b| b.get_array_memory_size()).sum());
            self.rows.extend((0..all.num_rows()).step_by(TAIL_BATCH).map(|at| all.slice(at, TAIL_BATCH.min(all.num_rows() - at))));
        }
        self.bounds.truncate(same);
        let unknown = |b: &RecordBatch| -> Lazy { (0..b.num_columns()).map(|_| std::sync::OnceLock::new()).collect() };
        self.bounds.extend(self.rows[self.bounds.len()..].iter().map(unknown));
        Ok(())
    }

    /// A tail read by column (`s`'s columns) with its rows of a batch or more held as pieces, cut at segments' ends: a
    /// piece closes once it has `PIECE` rows or at the last segment, so a fold, which stops at a segment, finds most of
    /// them whole. A big append's rows are several pieces of the same segments (`shared`), and `cores` pieces are made at once.
    /// Fewer rows than a batch stay as they are.
    async fn hold(&mut self, s: &SchemaRef, cores: usize) -> Result<()> {
        if self.rows.iter().map(|b| b.num_rows()).sum::<usize>() < TAIL_BATCH {
            return Ok(());
        }
        let rows = std::mem::take(&mut self.rows);
        let ends = std::mem::take(&mut self.ends);
        self.bounds.clear();
        self.ranges = Default::default();
        let (mut from, mut first, mut parts) = (0, None::<u64>, vec![]);
        for (i, &(n, end)) in ends.iter().enumerate() {
            first.get_or_insert(n);
            if end - from >= PIECE || i + 1 == ends.len() {
                let first = first.take().unwrap_or(n);
                parts.extend(shared(slice_rows(&rows, from, end - from)).into_iter().map(|rows| (first, n, rows, s.clone())));
                from = end;
            }
        }
        drop(rows); // (each piece's go as it is made)
        let made = futures::stream::iter(parts).map(|(first, last, rows, s)| async move {
            let rows = crate::spawns::on_a_core(move || crate::hot::Piece::of(&s, &rows)).await??;
            anyhow::Ok(Span { first, last, rows })
        });
        self.pieces.extend(made.buffered(cores).try_collect::<Vec<_>>().await?);
        self.bytes = self.pieces.iter().map(|p| p.rows.bytes()).sum();
        Ok(())
    }

    /// A whole tail as a read of its columns `asked` alone has it (`s`, their schema), not held yet.
    fn narrow(&mut self, asked: &[usize], s: &SchemaRef) -> Result<()> {
        self.a_row = self.bytes.div_ceil(self.rows.iter().map(|b| b.num_rows()).sum::<usize>().max(1));
        for b in &mut self.rows {
            *b = RecordBatch::try_new(s.clone(), asked.iter().map(|&i| b.column(i).clone()).collect())?;
        }
        self.bounds = self.bounds.iter().map(|b| asked.iter().map(|&i| b[i].clone()).collect()).collect();
        self.ranges = Default::default();
        self.of.1 .2 = s.fields().clone();
        self.bytes = self.rows.iter().map(|b| b.get_array_memory_size()).sum();
        Ok(())
    }

    /// As much of a tail read by column as a read of (`after`, `upto`] can use: its pieces of segments after `after` and up
    /// to `upto`. None where a piece holds segments on both sides of `after` (a fold stopped inside it). Its rows go when a
    /// piece is newer than the read, or rows were filed since `after`: the read takes them again from its `through`.
    fn within(&self, after: u64, upto: Option<u64>) -> Option<Tail> {
        let mut t = self.clone();
        t.pieces.retain(|p| p.last > after);
        if t.pieces.first().is_some_and(|p| p.first <= after) {
            return None;
        }
        let all = t.pieces.len();
        t.pieces.retain(|p| upto.is_none_or(|u| p.last <= u));
        if t.pieces.len() < all || t.ends.first().is_some_and(|e| e.0 <= after) {
            t.rows.clear();
            t.bounds.clear();
            t.ends.clear();
            t.ranges = Default::default();
            t.through = t.pieces.last().map_or(after, |p| p.last);
        }
        t.of.0 = after;
        t.through = t.through.max(after);
        t.bytes = t.pieces.iter().map(|p| p.rows.bytes()).sum::<usize>() + t.rows.iter().map(|b| b.get_array_memory_size()).sum::<usize>();
        Some(t)
    }

    /// The tail as it is kept in `most` bytes: whole where it fits, else its oldest pieces that do, so a log past the room
    /// costs a read of what is past it alone. Its rows go first: they are the newest, and `through` is then the last piece's.
    /// Pieces of the same segments go together, as `through` says all its rows are here.
    /// None when no piece is left.
    fn cut(mut self, most: usize) -> Option<Tail> {
        if self.bytes <= most {
            return Some(self);
        }
        self.rows.clear();
        self.bounds.clear();
        self.ends.clear();
        self.ranges = Default::default();
        let mut bytes: usize = self.pieces.iter().map(|p| p.rows.bytes()).sum();
        let mut gone = u64::MAX; // (the first segment of the oldest piece let go)
        while bytes > most || self.pieces.last().is_some_and(|p| p.last >= gone) {
            let p = self.pieces.pop()?;
            (bytes, gone) = (bytes - p.rows.bytes(), p.first);
        }
        self.through = self.pieces.last()?.last;
        self.bytes = bytes;
        Some(self)
    }
}

/// The rows of a piece as several cores make it: a piece from each `PIECE` rows or more, cut between batches alone, as a
/// piece holds its batches' strings whole.
fn shared(rows: Vec<RecordBatch>) -> Vec<Vec<RecordBatch>> {
    let mut left: usize = rows.iter().map(|b| b.num_rows()).sum();
    let (mut out, mut last, mut held) = (vec![], vec![], 0);
    for b in rows {
        if held >= PIECE && left >= PIECE {
            out.push(std::mem::take(&mut last));
            held = 0;
        }
        (held, left) = (held + b.num_rows(), left - b.num_rows());
        last.push(b);
    }
    out.push(last);
    out
}

/// Rows `from` to `from + len` of `rows`, as slices of their batches.
fn slice_rows(rows: &[RecordBatch], mut from: usize, mut len: usize) -> Vec<RecordBatch> {
    let mut out = vec![];
    for b in rows {
        if len == 0 {
            break;
        }
        if from >= b.num_rows() {
            from -= b.num_rows();
            continue;
        }
        let k = len.min(b.num_rows() - from);
        out.push(b.slice(from, k));
        (from, len) = (0, len - k);
    }
    out
}

/// Table `name`'s log rows that commits (`after`, `upto`] wrote past its files' mark, from its kept `Tail` in the form a
/// query of it reads (`sources`, `plain_scan`): in its stored names, a keyed table's with `_ord`, and the system columns
/// where `meta` has them. None where this node keeps none through the last of them that names it (past `TAILS`, or not read
/// yet): no row is read. Other tables' commits since don't count: the table's own rows are all here.
/// A GROUP BY over joins' weighing spans its change's log part so (`rerun::by_steps`, J8 P9).
pub(crate) async fn kept_tail(lake: &Lake, meta: &TableMeta, name: &str, after: u64, upto: u64) -> Result<Option<Vec<RecordBatch>>> {
    let meta = &*meta.reading();
    let (s, keyed, sys) = log_form(meta)?;
    let of = (meta.tiered, (keyed, sys, s.fields().clone()));
    let kept = tails_of(lake).lock().unwrap().get(name).and_then(|forms| forms.iter().find(|t| t.of == of).cloned());
    let Some(t) = kept else { return Ok(None) };
    let whole = t.through >= upto || listed(lake, name, Some(meta), t.through, Some(upto), false).await?.segs.is_empty();
    Ok(whole.then(|| t.between(after, upto)))
}

/// The form a query reads a table's log in (`Tail::of`): its read schema, a keyed table's with `_ord` last, whether it is keyed,
/// and whether it has the system columns. One place says it, so one kept tail serves each reader.
pub(crate) fn log_form(meta: &TableMeta) -> Result<(SchemaRef, bool, bool)> {
    let (schema, keyed) = (meta.read_schema()?, !meta.key.is_empty());
    let sys = meta.columns().any(|(c, _)| c == crate::text::ROW_ID);
    let mut fields = schema.fields().to_vec();
    if keyed {
        fields.push(Arc::new(Field::new("_ord", DataType::UInt64, false)));
    }
    Ok((Arc::new(Schema::new(fields)), keyed, sys))
}

/// A keyed table's log rows past its files up to segment `upto`, oldest first, as its queries read them (`sources_body`):
/// the batches of the tail the node keeps of it, read as far as `upto` and kept on, each with its columns' ranges.
/// None: they are more than the node keeps whole, which a plan reads by column (`tail_bounded`), or the name is another table's by now.
pub(crate) async fn log_rows(lake: &Lake, meta: &TableMeta, name: &str, upto: u64) -> Result<Option<Vec<(RecordBatch, Option<Lazy>)>>> {
    if upto <= meta.tiered {
        return Ok(Some(vec![]));
    }
    let (form, keyed, sys) = log_form(meta)?;
    let of = (meta.tiered, (keyed, sys, form.fields().clone()));
    let (kept, most) = {
        let tails = tails_of(lake);
        let mut tails = tails.lock().unwrap();
        (tails.get(name).and_then(|forms| forms.iter().find(|t| t.of == of).cloned()), tails.most())
    };
    let (through, bytes) = kept.as_ref().map_or((meta.tiered, 0), |t| (t.through, t.bytes));
    if through < upto {
        let new = listed(lake, name, Some(meta), through, Some(upto), false).await?;
        if bytes + new.bytes(name, &form, 0) > most {
            return Ok(None);
        }
        if let (Some(t), true) = (&kept, new.segs.is_empty()) {
            let (rows, bounds) = t.upto_bounded(upto);
            return Ok(Some(rows.into_iter().zip(bounds).collect()));
        }
    }
    let read = match tail_bounded(lake, name, meta, Some(upto), keyed, sys, &form, None, false).await {
        Err(e) if crate::codes::of(&e) == "40001" => return Ok(None),
        read => read?,
    };
    Ok(Some(read.map(|(rows, bounds, _)| rows.into_iter().zip(bounds).collect()).unwrap_or_default()))
}

/// A table's log rows past its files up to segment `upto` (None: as far as this node's view goes), as its queries read
/// them, through the table's kept `Tail`, with each whole batch's lazy bounds (`kept_by_bounds`) and the tail they are of
/// (`LogRows`); none when there are none.
/// `asked`: the columns of `s` the read takes. Rows past what the node keeps whole (`TAILS`) are read, and kept, in those
/// alone: each of a table's small changes during a load, joined to three million line items still in the log for four of
/// their sixteen columns, had unpacked every column of them, 0.9 s and 650 MB of its 1.3 s. Such a tail is held as pieces
/// (`Tail::hold`), so a read of the next commits takes the kept pieces of its own mark (`Tail::within`) and adds what is
/// new. Fewer are read whole: once for every query, and the next only adds what is new. What their columns' widths say is a
/// guess (a string's bytes are not in it), so rows read whole may be past that room: the columns asked are then kept as such a
/// tail (`Tail::narrow`), with what a row took, and the next read goes on from it. They were not kept at all, and every query
/// of a table with 1.4 to 1.7 million line items in the log read them again.
/// `stood`: `meta` is known to have the name as of `upto` (`stands`, or a table set aside, whose end is `upto`). Else it is asked once the
/// log is read, and refused where another table has it. (Not where a kept tail has every row: who read it into there asked.)
#[allow(clippy::too_many_arguments)]
async fn tail_bounded(lake: &Lake, table: &str, meta: &TableMeta, upto: Option<u64>, keyed: bool, sys: bool, s: &SchemaRef, asked: Option<&[usize]>, stood: bool) -> Result<Option<(Vec<RecordBatch>, Vec<Option<Lazy>>, Arc<Tail>)>> {
    let after = meta.tiered;
    if upto.is_some_and(|u| u <= after) {
        return Ok(None); // (a slice of a spread query that reads no log)
    }
    let of_it = |t: &Arc<Tail>, u: u64| {
        let (rows, bounds) = t.upto_bounded(u);
        (!rows.is_empty() || !t.pieces.is_empty()).then(|| (rows, bounds, t.clone()))
    };
    let narrow = asked.filter(|a| a.len() < s.fields().len()).map(|a| anyhow::Ok((a, Arc::new(s.project(a)?)))).transpose()?;
    let (mut s, mut only) = (s.clone(), false);
    loop {
        let form = (keyed, sys, s.fields().clone());
        let (found, a_row, most) = {
            let tails = tails_of(lake);
            let mut tails = tails.lock().unwrap();
            let forms = tails.get(table).map_or(&[][..], |forms| forms);
            let found = forms.iter().find(|t| t.of.1 == form && match only {
                true => t.of.0 <= after, // (read by column: a form of an older mark, its pieces of the segments since `after`)
                false => t.of.0 == after,
            }).cloned();
            (found, forms.iter().map(|t| t.a_row).max().unwrap_or(0), tails.most())
        };
        let kept: Option<Arc<Tail>> = match (only, found) {
            (true, Some(t)) => t.within(after, upto).map(Arc::new),
            (_, found) => found,
        };
        if let (Some(t), Some(u)) = (&kept, upto) {
            if u <= t.through {
                return Ok(of_it(t, u));
            }
        }
        let mut t = kept.map_or_else(|| Tail { of: (after, form), through: after, a_row, ..Default::default() }, |t| t.as_ref().clone());
        let listed = listed(lake, table, Some(meta), t.through, upto, false).await?;
        if !stood {
            same(lake, table, meta, lake.cat.meta(&table_key(table)).await?.as_deref())?;
        }
        if let Some((_, n)) = narrow.as_ref().filter(|_| !only && t.bytes + listed.bytes(table, &s, a_row) > most) {
            (s, only) = (n.clone(), true);
            continue;
        }
        t.add(segments_read(lake, table, &listed, keyed, sys, false, false, only.then_some(&s)).await?, &s)?;
        t.through = t.through.max(listed.seen);
        if let Some((asked, n)) = narrow.as_ref().filter(|_| !only && t.bytes > most) {
            t.narrow(asked, n)?;
            (s, only) = (n.clone(), true);
        }
        if only {
            t.hold(&s, lake.partitions()).await?;
        }
        let t = Arc::new(t);
        let kept = match only {
            true => t.as_ref().clone().cut(most),
            false => (t.bytes <= most).then(|| t.as_ref().clone()),
        };
        if let Some(k) = kept {
            keep(&mut tails_of(lake).lock().unwrap(), table, Arc::new(k));
        }
        return Ok(of_it(&t, upto.unwrap_or(u64::MAX)));
    }
}

/// Keeps `t` as its table's tail of its form, in the cache `c` (with its total bytes). A newer
/// mark wins over what is kept for the form. Nothing is kept while any form of the table has a
/// newer mark: a slice read at an older one, as its coordinator saw it, keeps none, whichever
/// form it reads. A kept tail drops the other forms' tails of the table at an older mark, but for the
/// pieces they hold past the new one (`Tail::within`). Past `TAILS` the table's oldest forms go until it fits alone, then the least recently used tables' tails. The cache is by
/// table, so a keep looks at its table's few forms, under the lock, not at every table's twice.
fn keep(c: &mut Tails, table: &str, t: Arc<Tail>) {
    if c.get(table).is_some_and(|forms| forms.iter().any(|o| o.of.0 > t.of.0 || (o.of == t.of && t.through <= o.through))) {
        return;
    }
    let mut forms = c.pop(table).unwrap_or_default();
    // (its form's tail it replaces; another form's at an older mark goes, or goes on with its pieces past the new one)
    forms.retain_mut(|o| {
        if o.of.1 != t.of.1 && o.of.0 < t.of.0 {
            let Some(on) = (!o.pieces.is_empty()).then(|| o.within(t.of.0, None)).flatten().filter(|on| !on.pieces.is_empty()) else { return false };
            *o = Arc::new(on);
        }
        o.of.1 != t.of.1
    });
    if t.bytes <= c.most() {
        forms.push(t); // (one past the whole bound is not kept, and pushes nothing out: the tails it replaces go, the rest stay)
    }
    let mut bytes = forms.iter().map(|o| o.bytes).sum::<usize>();
    while bytes > c.most() {
        bytes -= forms.remove(0).bytes; // (the table alone past the bound: its oldest forms go)
    }
    if !forms.is_empty() {
        let _ = c.put(table.to_string(), forms, bytes);
    }
}

/// What this node keeps of `table`'s tail: each form's mark, the segment it is read through, its rows and its columns (a
/// test's message, where one isn't kept).
#[cfg(test)]
pub(crate) fn kept_forms(lake: &Lake, table: &str) -> Vec<(u64, u64, usize, usize)> {
    let forms = |f: &Vec<Arc<Tail>>| f.iter().map(|t| (t.of.0, t.through, t.rows.iter().map(|b| b.num_rows()).sum::<usize>() + t.pieces.iter().map(|p| p.rows.rows()).sum::<usize>(), t.of.1 .2.len())).collect();
    tails_of(lake).lock().unwrap().peek(table).map(forms).unwrap_or_default()
}

/// Starts this node's kept tails again, holding at most `bytes` of them.
#[cfg(test)]
pub(crate) fn keep_tails_within(lake: &Lake, bytes: usize) { *tails_of(lake).lock().unwrap() = Tails::new(bytes); }

/// Tables' tails as queries read them (`tails_of`): by table, one a form, each table charged its forms' bytes.
pub type Tails = crate::ledger::ByteLru<String, Vec<Arc<Tail>>>;

/// An empty `Tails`, holding at most `TAILS`.
pub fn tails() -> Tails { Tails::new(TAILS) }

/// The lake's tables' tails under their `Mutex`, newtyped so base's state trait and charge can be implemented for them here
/// (the orphan rule: a `Mutex` is foreign to this crate).
pub struct TailsCell(std::sync::Mutex<Tails>);

impl std::ops::Deref for TailsCell {
    type Target = std::sync::Mutex<Tails>;
    fn deref(&self) -> &Self::Target { &self.0 }
}

impl crate::ledger::Charged for TailsCell {
    fn held(&self) -> usize { crate::ledger::Charged::held(&self.0) }
    fn give_back(&self, bytes: usize) -> usize { crate::ledger::Charged::give_back(&self.0, bytes) }
    fn gives_back(&self) -> bool { crate::ledger::Charged::gives_back(&self.0) }
}

/// A lake's tables' tails, made as it opens (`lake_state::Registered::add_at_open`): its caches give memory back in the
/// order it lists them (`Lake::caches`), and every query of a table reads them.
impl crate::lake_state::LakeState for TailsCell {
    const NAME: &'static str = "tails";
    const ABOUT: &'static str = "tables' tails as queries read them: by table, one a form";

    fn make() -> Self { TailsCell(std::sync::Mutex::new(tails())) }

    fn cache(self: Arc<Self>) -> Option<Arc<dyn crate::ledger::Charged>> { Some(self) }
}

/// This lake's tables' tails as queries read them (`Tails`).
pub fn tails_of(lake: &Lake) -> Arc<TailsCell> { lake.state::<TailsCell>().expect("the engine keeps a lake's tails (`engine::ENGINE`)") }

/// Table `name`'s `$deleted` as a statement reads it that found the table's entry `meta`: None, no row of it changed. **The one place a read
/// asks the catalog by name after its table's entry is read**: asked as the statement is planned, once the end of the log it reads is
/// fixed, and kept with the plan (`Pruned::deleted`), as by the scan the name may be another table's, whose `$deleted` holds none of
/// this one's old rows and whose log starts later. The name is `meta`'s still, so up to that end every row of the log under it is
/// too; where it isn't, the statement is refused, and planned again (`session_reading`).
/// (A change makes `{t}$deleted` in or before its commit, so an entry that says it has none now says no row up to the end is a
/// change's. An entry read before a table's first UPDATE, its log read past it, kept both versions of the row: `harness.py attached`.)
pub(crate) async fn stands(lake: &Lake, name: &str, meta: &TableMeta) -> Result<Option<Arc<TableMeta>>> {
    if !meta.key.is_empty() || meta.ext.is_some() {
        return Ok(None); // (a keyed table's log is read as it is planned, and asks then: `tail_bounded`; files outside the lake have none)
    }
    let key = table_key(name);
    if !meta.changed {
        let now = lake.cat.meta(&key).await?;
        same(lake, name, meta, now.as_deref())?;
        if !now.is_some_and(|m| m.changed) {
            return Ok(None);
        }
    }
    let keys = [key, table_key(&crate::sys::deleted(name))]; // (both of one commit)
    let got = lake.cat.get_many(&keys).await?.found;
    let entry = |i: usize| got[i].as_ref().map(|raw| lake.cat.parsed(&keys[i], raw)).transpose();
    same(lake, name, meta, entry(0)?.as_deref())?;
    entry(1)
}

/// Refuses a read of `meta`, found under `name`, where `now`, the entry there by now, is another table's (`Itself`). A table this
/// session's transaction made or renamed is its own: nobody else's entry says what it is.
fn same(lake: &Lake, name: &str, meta: &TableMeta, now: Option<&TableMeta>) -> Result<()> {
    match now.is_some_and(|now| now.itself(name) == meta.itself(name)) || crate::txn::own_in(lake, name).is_some() {
        true => Ok(()),
        false => Err(gone_since(name)),
    }
}

/// What a read of table `name` is refused with where it was replaced, dropped or renamed as it was planned.
pub(crate) fn gone_since(name: &str) -> anyhow::Error { crate::codes::coded("40001", format!("{name} changed while the statement read it: run it again")) }

/// All rows of a table (files ∪ tail up to `upto`); upsert tables carry `_ord` (0 for files). `stood`: `tail_bounded`'s.
pub async fn raw(lake: &Lake, ctx: &SessionContext, name: &str, meta: &TableMeta, upto: Option<u64>, stood: bool, scope: &crate::rights::Scope) -> Result<DataFrame> {
    let (tail, files) = sources(lake, ctx, name, meta, upto, stood, scope).await?;
    Ok(match tail.into_iter().chain(files).reduce(|a, b| a.union(b).expect("same schema")) {
        Some(df) => df,
        None => empty(ctx, meta)?,
    })
}

/// An append table whose rows have changed (`change.rs`): its rows but the old versions that
/// `{t}$deleted` holds (every (`_row_id`, `_version`) in it) from the changes not yet purged out
/// of its files (`tier::purge`). Those are few next to the table's rows, so they are held as a list
/// that a filter asks (`old_rows.rs`); only the files whose ranges can hold one of them, and the
/// log, go through it, and with none waiting the table reads as if it never changed.
/// `at`: the commit the whole query reads as of, up to which `{t}$deleted` is read — a slice of a
/// spread query may read none of the table's log itself (`upto` 0), but its files hold rows
/// changed since. `deleted`: its `{t}$deleted`, as it was planned (`stands`).
async fn current(lake: &Lake, ctx: &SessionContext, name: &str, meta: &TableMeta, upto: Option<u64>, at: Option<u64>, deleted: &TableMeta, scope: &crate::rights::Scope) -> Result<DataFrame> {
    use crate::sys::with_sys;
    let upto = upto.unwrap_or_else(|| lake.visible());
    let at = at.unwrap_or(upto); // (as of one commit: a change writes both. The `upto` given, None, in its place
    // read every old row while the table's own were read to `visible`: a reader whose view is behind
    // its catalog's entries lost a changed row, `harness.py attached`)
    let dead = dead(lake, ctx, name, meta, at, deleted, scope).await?;
    if dead.rows.is_empty() {
        return raw(lake, ctx, name, meta, Some(upto), true, scope).await;
    }
    let of = format!("{name} {}..{at}", meta.purged());
    let (touched, clean): (Vec<DataFile>, Vec<DataFile>) = meta.files.iter().cloned().partition(|f| crate::sys::holds(&dead.rows, f));
    let meta = with_sys(meta);
    let clean = match clean.is_empty() {
        true => None, // (not a read of no rows: a union with one knows nothing of its columns)
        false => Some(raw(lake, ctx, name, &{ let mut entry = meta.clone(); entry.files = clean; entry }, Some(meta.tiered), true, scope).await?), // (the log goes with the touched files)
    };
    let touched = raw(lake, ctx, name, &{ let mut entry = meta; entry.files = touched; entry }, Some(upto), true, scope).await?;
    let live = touched.filter(crate::old_rows::stands(dead, of))?;
    Ok(match clean {
        Some(clean) => clean.union(live)?,
        None => live,
    })
}

/// The rows of append table `name` whose `_row_id` is one of `ids`, as of commit `at`, with their system columns. A few are asked for
/// of its files and its log in one plan, where a scan of the table by a statement is a plan inside the statement's; many are joined to it.
pub(crate) async fn rows_by_id(lake: &Lake, name: &str, ids: Vec<i64>, at: u64, scope: &crate::rights::Scope) -> Result<Vec<RecordBatch>> {
    use crate::text::ROW_ID;
    if ids.len() > 256 {
        let ctx = session_for(lake, &format!("SELECT {ROW_ID} FROM {}", crate::write::sql_name(name)), "", Some(at), scope).await?;
        let of = Arc::new(Schema::new(vec![Field::new("__id", DataType::Int64, false)]));
        let of = ctx.read_batch(RecordBatch::try_new(of, vec![Arc::new(datafusion::arrow::array::Int64Array::from(ids))])?)?;
        return Ok(ctx.table(table_ref(name)).await?.join(of, JoinType::LeftSemi, &[ROW_ID], &["__id"], None)?.collect().await?);
    }
    let keys = [table_key(name), table_key(&crate::sys::deleted(name))]; // (both of one commit)
    let got = lake.cat.get_many(&keys).await?.found;
    let entry = |i: usize| got[i].as_ref().map(|raw| lake.cat.parsed(&keys[i], raw)).transpose();
    let meta = entry(0)?.with_context(|| format!("no table {name}"))?;
    let meta = crate::sys::with_sys(&meta);
    let within = col(ROW_ID).in_list(ids.into_iter().map(lit).collect(), false);
    let files = crate::manifest::pruned(lake, &meta, None, &[within.clone()], &meta.schema()?).await?;
    let meta = { let mut entry = meta; entry.files = files; entry.sealed = None; entry };
    let ctx = lake.session();
    let rows = match entry(1)?.filter(|_| meta.changed) {
        Some(deleted) => current(lake, &ctx, name, &meta, Some(at), Some(at), &deleted, scope).await?,
        None => raw(lake, &ctx, name, &meta, Some(at), true, scope).await?,
    };
    Ok(rows.filter(within)?.collect().await?)
}

/// A changed table's old rows (`_row_id`, `_version`) from the changes after its last purge up to commit `at` (`{t}$deleted`'s
/// files may be newer than the query's snapshot): those its last reads listed (`old_rows::Kept`), and what has come since.
async fn dead(lake: &Lake, ctx: &SessionContext, name: &str, meta: &TableMeta, at: u64, deleted: &TableMeta, scope: &crate::rights::Scope) -> Result<Arc<crate::old_rows::OldRows>> {
    use crate::sys::with_sys;
    use crate::text::{ROW_ID, VERSION};
    use datafusion::arrow::array::{Array, AsArray};
    use datafusion::arrow::datatypes::Int64Type;
    if deleted.columns().next().is_none() {
        return Ok(Default::default()); // (an empty one: none kept)
    }
    let (after, table) = (meta.purged(), crate::sys::deleted(name));
    let (kept, which) = (lake.state::<crate::old_rows::Kept>()?, (meta.itself(name), meta.begins()));
    let (listed, old) = kept.upto(&table, &which, after, at).unwrap_or((after, Default::default()));
    let within = col(VERSION).gt(lit(listed as i64)).and(col(VERSION).lt_eq(lit(at as i64)));
    let dmeta = with_sys(deleted);
    let files = crate::manifest::pruned(lake, &dmeta, None, &[within.clone()], &dmeta.schema()?).await?;
    let dmeta = { let mut entry = dmeta; entry.files = files; entry.sealed = None; entry };
    let mut runs = match dmeta.files.is_empty() {
        true => vec![],
        false => raw(lake, ctx, &table, &dmeta, Some(dmeta.tiered), true, scope).await?.filter(within)?.select_columns(&[ROW_ID, "_old_version", VERSION])?.collect().await?,
    };
    let of_files = runs.len();
    let (form, keyed, sys) = log_form(&dmeta)?;
    runs.extend(tail_bounded(lake, &table, &dmeta, Some(at), keyed, sys, &form, None, true).await?.map(|(rows, ..)| rows).unwrap_or_default()); // (as they lie: a plan of a few rows took longer than reading them)
    let (mut more, mut to) = (vec![], listed as i64);
    for (i, b) in runs.iter().enumerate() {
        let column = |c: &str| anyhow::Ok(b.column_by_name(c).with_context(|| format!("{table} has no {c}"))?.as_primitive::<Int64Type>());
        let since = column(VERSION)?;
        debug_assert!(i < of_files || since.null_count() > 0 || since.values().is_sorted(), "the log's rows of {table} lie by commit");
        if since.null_count() == 0 && since.values().last().is_none_or(|last| *last <= listed as i64) {
            continue; // (the log's rows lie by commit: all of these are listed; a file's here are all past `listed`)
        }
        let (ids, versions) = (column(ROW_ID)?, column("_old_version")?);
        let ours = |v: i64| v > listed as i64 && v <= at as i64;
        match ids.null_count() + versions.null_count() == 0 && since.values().iter().all(|v| ours(*v)) {
            true => more.extend(ids.values().iter().copied().zip(versions.values().iter().copied())),
            false => more.extend(ids.iter().zip(versions).zip(since).filter_map(|((i, v), s)| Some((i?, v?)).filter(|_| s.is_some_and(ours)))),
        }
        to = to.max(since.iter().flatten().filter(|v| ours(*v)).max().unwrap_or(to));
    }
    if more.is_empty() {
        return Ok(old);
    }
    let old = Arc::new(old.and(&more));
    kept.put(&table, which, after, to as u64, &old);
    Ok(old)
}

/// A table's rows as separate reads: the log tail up to `upto` (if any rows), and the files.
/// Upsert tables get one read per generation of files, newest first, and `_ord` on every row: a
/// newer file's rows above an older one's, and log rows (`log::ord`) above both.
/// Other tables read all their files as one (merge tables combine rows in any order). `stood`: `tail_bounded`'s.
/// (Boxed where it is made: one copy of its body in the program, not one in each codegen unit that awaits it, step 16.)
pub fn sources<'a>(lake: &'a Lake, ctx: &'a SessionContext, name: &'a str, meta: &'a TableMeta, upto: Option<u64>, stood: bool, scope: &'a crate::rights::Scope) -> futures::future::BoxFuture<'a, Result<(Option<DataFrame>, Vec<DataFrame>)>> {
    Box::pin(sources_body(lake, ctx, name, meta, upto, stood, scope))
}

/// `sources`'s body, as its box polls it.
async fn sources_body(lake: &Lake, ctx: &SessionContext, name: &str, meta: &TableMeta, upto: Option<u64>, stood: bool, scope: &crate::rights::Scope) -> Result<(Option<DataFrame>, Vec<DataFrame>)> {
    if let Some(spec) = &meta.ext {
        let files = meta.files.iter().collect::<Vec<_>>(); // (files outside the lake: no log, no hot columns)
        return Ok((None, if files.is_empty() { vec![] } else { vec![crate::ext::read(lake, ctx, &files, &meta.read_schema()?, spec, meta.outside.as_ref(), scope).await?] }));
    }
    let meta = &*meta.reading(); // (a merge table's markers, `_reset`: its reads leave out what they mark, by `_ord`)
    let (schema, keyed, upsert) = (meta.read_schema()?, !meta.key.is_empty(), !meta.key.is_empty() && meta.merge.is_empty());
    let mut files = vec![];
    if upsert || (keyed && meta.resets) {
        let mut by_ord: std::collections::BTreeMap<u64, Vec<&DataFile>> = Default::default();
        for f in &meta.files {
            by_ord.entry(f.ord).or_default().push(f);
        }
        for (ord, group) in by_ord.into_iter().rev() {
            files.push(read_files(lake, ctx, group, meta, &schema).await?.with_column("_ord", lit(crate::log::ord(ord, 0)))?);
        }
    } else if !meta.files.is_empty() {
        let df = read_files(lake, ctx, meta.files.iter().collect(), meta, &schema).await?;
        files.push(if keyed { df.with_column("_ord", lit(0u64))? } else { df });
    }
    let Some((batches, _, tail)) = whole_log(lake, name, meta, upto, stood).await? else { return Ok((None, files)) };
    debug_assert!(tail.pieces.is_empty(), "a whole read of the log has no pieces (`only` is not set)");
    Ok((Some(ctx.read_table(Arc::new(LogRows { schema: batches[0].schema(), batches, tail, known: known_in(ctx) }))?), files))
}

/// A table's rows in the log past its files, up to segment `upto`, in all of its columns, a keyed table's with `_ord`
/// (`tail_bounded`); None: there are none. (Its own schema, so every batch agrees; with the system columns where `meta` has them.)
pub(crate) async fn whole_log(lake: &Lake, name: &str, meta: &TableMeta, upto: Option<u64>, stood: bool) -> Result<Option<(Vec<RecordBatch>, Vec<Option<Lazy>>, Arc<Tail>)>> {
    let (form, keyed, sys) = log_form(meta)?;
    tail_bounded(lake, name, meta, upto, keyed, sys, &form, None, stood).await
}

/// Parquet files as one read: through the hot columns (`hot.rs`) when they're on, which read a
/// file with a lineage or deleted rows as `files_once` does.
async fn read_files(lake: &Lake, ctx: &SessionContext, files: Vec<&DataFile>, meta: &TableMeta, schema: &SchemaRef) -> Result<DataFrame> {
    if !crate::hot::of(lake).on() {
        return files_once(lake, ctx, &files, meta, schema).await;
    }
    // (the files of one round of a keyed table hold a key once)
    let known = match &meta.key[..] {
        [key] if files.iter().all(|f| f.ord == files[0].ord) => crate::hot::each_once(known_in(ctx), key),
        _ => known_in(ctx),
    };
    Ok(ctx.read_table(Arc::new(hot_files(lake, files.into_iter().cloned().collect(), meta, schema, known, None, vec![])))?)
}

/// What the catalog knows of the columns of the table whose read `ctx` plans (`Pruned::planned`), by name.
fn known_in(ctx: &SessionContext) -> Arc<std::collections::HashMap<String, crate::hot::Known>> { ctx.state_ref().read().config().get_extension().unwrap_or_default() }

pub(crate) fn hot_files(lake: &Lake, files: Vec<DataFile>, meta: &TableMeta, schema: &SchemaRef, known: Arc<std::collections::HashMap<String, crate::hot::Known>>, cuts: Option<Arc<crate::scan::Ranges>>, log: Vec<crate::hot::Piece>) -> crate::hot::HotFiles {
    let meta = { let mut t = TableMeta::with_list(meta.list().clone()); t.key = meta.key.clone(); t }; // (what reading a file takes of its table)
    crate::hot::HotFiles { lake: lake.arc(), files, schema: schema.clone(), meta, known, cuts, log }
}

/// An append table that never changed, read through the hot columns, as a plan: its log tail and
/// its files side by side, as `raw` reads them. Planned here, not as a query of its own: that
/// query's optimizer passes are the ones the whole query runs over it again anyway, and they were
/// a sixth of a dashboard query's time while rows streamed in.
async fn plain_scan(lake: &Lake, state: &dyn datafusion::catalog::Session, name: &str, meta: &TableMeta, files: Vec<DataFile>, upto: Option<u64>, projection: Option<&Vec<usize>>, filters: &[Expr], known: Arc<std::collections::HashMap<String, crate::hot::Known>>, cuts: Option<Arc<crate::scan::Ranges>>) -> Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
    use datafusion::datasource::memory::MemorySourceConfig;
    let schema = meta.read_schema()?;
    let sys = meta.columns().any(|(c, _)| c == crate::text::ROW_ID);
    let mut parts: Vec<Arc<dyn datafusion::physical_plan::ExecutionPlan>> = vec![];
    let asked = projection.map(|p| (0..schema.fields().len()).filter(|i| p.contains(i) || (p.is_empty() && *i == 0)).collect::<Vec<_>>());
    let mut log = vec![]; // (a tail read by column: its pieces, held beside the files)
    if let Some((rows, bounds, tail)) = tail_bounded(lake, name, meta, upto, false, sys, &schema, asked.as_deref(), true).await? {
        // (the table's columns, or those asked alone; a tail of pieces alone has no rows to name them)
        let held = rows.first().map_or_else(|| Arc::new(Schema::new(tail.of.1 .2.clone())), |b| b.schema());
        let batches = kept_by_bounds(rows, &bounds, filters, &held);
        if !batches.is_empty() {
            let projection = projection.map(|p| p.iter().map(|&i| held.index_of(schema.field(i).name())).collect::<Result<Vec<_>, _>>()).transpose()?;
            parts.push(LogRows { schema: held, batches, tail: tail.clone(), known: known.clone() }.read(projection.as_ref())?);
        }
        log = tail.pieces.iter().map(|p| p.rows.clone()).collect();
    }
    if !files.is_empty() || !log.is_empty() {
        parts.push(hot_files(lake, files, meta, &schema, known, cuts, log).scan(state, projection, &[], None).await?);
    }
    if parts.is_empty() {
        parts.push(MemorySourceConfig::try_new_exec(&[vec![]], schema, projection.cloned())?);
    }
    Ok(datafusion::physical_plan::union::UnionExec::try_new(parts)?)
}

/// The log tail's batches that may hold rows matching `filters` (`scan::may_match` over each batch's bounds, as HotSource
/// skips a file's batches): the scan's filters stay above it, so a batch they rule out holds no row it keeps. A by-key run's
/// reads of a table's newest commits then skip the batches outside its keys and versions whether or not a tiering round
/// has filed them first (J8 P8, keys at SF1: a by-key run's key-range read took 1,951,296 rows of the tail where the same
/// read of files took 1,353,280). A column's bounds are worked out on the first scan that asks for them, and kept.
pub(crate) fn kept_by_bounds(tail: Vec<RecordBatch>, bounds: &[Option<Lazy>], filters: &[Expr], schema: &SchemaRef) -> Vec<RecordBatch> {
    let Some(keep) = held_by_bounds(&tail, bounds, filters, schema) else { return tail };
    tail.into_iter().zip(keep).filter(|(_, k)| *k).map(|(b, _)| b).collect()
}

/// Which of them those are; None: all, by filters that ask for no column with bounds. (`tail` as the log has it, every column and
/// row of a batch, as its bounds are kept for all who read the log.)
pub(crate) fn held_by_bounds(tail: &[RecordBatch], bounds: &[Option<Lazy>], filters: &[Expr], schema: &SchemaRef) -> Option<Vec<bool>> {
    let asks = filters.iter().any(|f| f.column_refs().iter().any(|c| schema.field_with_name(&c.name).is_ok_and(|field| crate::scan::has_bounds(field.data_type()))));
    (asks && !tail.is_empty()).then(|| crate::scan::may_match(&TailBounds { batches: tail, bounds, schema }, filters, schema))
}

/// A log tail's batches as the containers `scan::may_match` decides over: each column's least or greatest value in each
/// whole batch (null for a batch cut short, or with none, which is kept).
struct TailBounds<'a> {
    batches: &'a [RecordBatch],
    bounds: &'a [Option<Lazy>], // (beside `batches`, one each)
    schema: &'a SchemaRef,      // the batches' columns, in their order
}

impl TailBounds<'_> {
    fn values(&self, c: &datafusion::common::Column, max: bool) -> Option<ArrayRef> {
        use datafusion::common::ScalarValue;
        let i = self.schema.index_of(&c.name).ok()?;
        let one = |(j, b): (usize, &RecordBatch)| -> Option<ScalarValue> {
            let r = bounds_of(b, self.bounds.get(j)?.as_ref()?, i)?;
            ScalarValue::try_from_array(&r[max as usize], 0).ok()
        };
        let values: Vec<Option<ScalarValue>> = self.batches.iter().enumerate().map(one).collect();
        if values.iter().all(Option::is_none) {
            return None;
        }
        let null = ScalarValue::try_from(self.schema.field(i).data_type()).ok()?;
        ScalarValue::iter_to_array(values.into_iter().map(|v| v.unwrap_or_else(|| null.clone()))).ok()
    }
}

impl datafusion::physical_optimizer::pruning::PruningStatistics for TailBounds<'_> {
    fn min_values(&self, c: &datafusion::common::Column) -> Option<ArrayRef> { self.values(c, false) }
    fn max_values(&self, c: &datafusion::common::Column) -> Option<ArrayRef> { self.values(c, true) }
    fn num_containers(&self) -> usize { self.batches.len() }
    fn null_counts(&self, _: &datafusion::common::Column) -> Option<ArrayRef> { None }
    fn row_counts(&self) -> Option<ArrayRef> { None }
    fn contained(&self, _: &datafusion::common::Column, _: &std::collections::HashSet<datafusion::common::ScalarValue>) -> Option<datafusion::arrow::array::BooleanArray> { None }
}

/// Files of a table as one read, as `read_files` reads them but not through the hot columns (and
/// so not loading them there: maintenance reads a file once). A file with deleted rows is read
/// without them, one with a lineage with its rows' system columns from it (`scan.rs`).
/// (Boxed where it is made: one copy of its body in the program, not one in each codegen unit that awaits it, step 16.)
pub fn files_once<'a>(lake: &'a Lake, ctx: &'a SessionContext, files: &'a [&'a DataFile], meta: &'a TableMeta, schema: &'a SchemaRef) -> futures::future::BoxFuture<'a, Result<DataFrame>> {
    Box::pin(files_once_body(lake, ctx, files, meta, schema))
}

/// `files_once`'s body, as its box polls it.
async fn files_once_body(lake: &Lake, ctx: &SessionContext, files: &[&DataFile], meta: &TableMeta, schema: &SchemaRef) -> Result<DataFrame> {
    let stores = crate::scan::by_store(|p| lake.full(p), files);
    if stores.len() > 1 {
        let mut parts = vec![];
        for files in &stores {
            parts.push(files_once(lake, ctx, files, meta, schema).await?);
        }
        return union_all(parts);
    }
    let (adopted, own): (Vec<&DataFile>, Vec<&DataFile>) = files.iter().copied().partition(|f| f.lineage.is_some());
    // (a keyed table's positions are the older versions its newer files hold: what others read; its own reads take the newest anyway)
    let (deleted, own): (Vec<&DataFile>, Vec<&DataFile>) = own.into_iter().partition(|f| !f.deletes.is_empty() && meta.key.is_empty());
    let mut parts = vec![];
    // (planned from their entries, as `hot::HotFiles` plans them: no footer read to plan; and a spread query's share of a
    // file by byte ranges, its session's, so whatever its sizes: only that scan reads a file by ranges, `query::Pruned`)
    let cuts = ctx.state_ref().read().config().get_extension::<crate::scan::Ranges>();
    let cut = |f: &DataFile| cuts.as_ref().is_some_and(|c| c.by.contains_key(&f.path));
    let (planned, footed): (Vec<&DataFile>, Vec<&DataFile>) = own.into_iter().partition(|f| cut(f) || crate::scan::sized(f, schema));
    if let Some(c) = &cuts {
        c.read.store(true, std::sync::atomic::Ordering::Relaxed);
    }
    if !planned.is_empty() {
        let files = crate::scan::own(|p| lake.full(p), &planned, schema)?;
        let files = match &cuts {
            Some(c) => crate::scan::cut(files, &planned, &c.by),
            None => files,
        };
        parts.push(ctx.read_table(Arc::new(files))?);
    }
    if !footed.is_empty() {
        crate::metrics::add(&lake.node.metrics.footers_planned, footed.len() as u64);
        for (format, footed) in crate::file_formats::by_format(footed)? {
            parts.push(crate::file_formats::read(ctx, format, footed.iter().map(|f| lake.full(&f.path)).collect(), Some(schema.clone())).await?);
        }
    }
    if !deleted.is_empty() {
        parts.push(crate::lake_scan::with_deletes(lake, ctx, &deleted, schema).await?);
    }
    if !adopted.is_empty() {
        parts.push(crate::lake_scan::adopted(lake, ctx, &adopted, meta, schema).await?);
    }
    union_all(parts)
}

fn union_all(parts: Vec<DataFrame>) -> Result<DataFrame> {
    let mut all = parts.into_iter();
    let first = all.next().ok_or_else(|| anyhow::anyhow!("no files"))?;
    all.try_fold(first, |a, b| Ok(a.union(b)?))
}

fn empty(ctx: &SessionContext, meta: &TableMeta) -> Result<DataFrame> {
    let df = ctx.read_table(Arc::new(MemTable::try_new(meta.reading().read_schema()?, vec![vec![]])?))?;
    Ok(if meta.key.is_empty() { df } else { df.with_column("_ord", lit(0u64))? })
}

/// An upsert table as its users see it: the newest row of each key, deleted ones left out.
/// Every file holds one row per key, so rather than group all rows by key, each source keeps the
/// rows whose key no newer source has — an anti-join against the newer keys, which are usually
/// few (the log tail and recent files) — and only the log tail is deduplicated itself. A table
/// that is one compacted file reads as that file.
/// `facts`: its version's, where it is read as one scan (`newest::reads`).
async fn upsert_view(lake: &Lake, ctx: &SessionContext, name: &str, meta: &TableMeta, facts: Option<Arc<Facts>>, upto: Option<u64>, scope: &crate::rights::Scope) -> Result<Arc<dyn TableProvider>> {
    if let Some(facts) = facts {
        let rows = crate::newest::Newest::of(lake, name, meta, facts, upto).await?;
        return Ok(live_frame(meta, ctx.read_table(Arc::new(rows))?)?.into_view());
    }
    let (tail, files) = sources(lake, ctx, name, meta, upto, false, scope).await?;
    match newest_rows(lake, meta, tail, files).await? {
        Some(rows) => Ok(rows.into_view()),
        None => Ok(Arc::new(MemTable::try_new(meta.read_schema()?, vec![vec![]])?)),
    }
}

/// Each key's newest row, deleted ones left out (`live`), of an upsert table's `tail` (the log's rows, above every part:
/// deduplicated itself, its delete markers still shadowing) and its `parts`, each holding one row per key, the newest
/// first (`newest_frame`): `upsert_view`'s read, and a keyed table's as of a commit (`past::keyed`). None with neither.
pub(crate) async fn newest_rows(lake: &Lake, meta: &TableMeta, tail: Option<DataFrame>, parts: Vec<DataFrame>) -> Result<Option<DataFrame>> {
    let mut all = vec![];
    if let Some(t) = tail {
        let aux = lake.session(); // (the tail's SQL reads `__tail` in its own context: SHOW TABLES lists only tables)
        aux.register_table("__tail", t.into_view())?;
        all.push(aux.sql(&latest_sql(meta, "__tail", false, true)).await?); // (delete markers still shadow)
    }
    all.extend(parts);
    if all.is_empty() {
        return Ok(None);
    }
    Ok(Some(newest_frame(meta, all)?))
}

/// The query `upsert_view` reads its parts with (`parts`: the newest first): each part's rows tagged with its place, less
/// the rows whose key a newer part has. Which part is each key's newest is worked out once, from the keys of every part
/// but the oldest, so k parts make 2k - 1 scans and one join, not k(k+1)/2 scans and k - 1 joins (P1's upserts planned
/// the merge for a fifth of their CPU: l1-wip/upsert-cost-1130.md). A filter on the key reaches every scan, through the
/// join and the grouping. Built with DataFusion's frames, so a read plans no SQL text (12-14 upsert profile: planning it
/// was 7% of a keyed upsert).
fn newest_frame(meta: &TableMeta, parts: Vec<DataFrame>) -> Result<DataFrame> { live_frame(meta, newest_of(meta, parts)?) }

/// The same, deleted rows too.
pub(crate) fn newest_of(meta: &TableMeta, parts: Vec<DataFrame>) -> Result<DataFrame> {
    use datafusion::common::{Column, JoinType, TableReference};
    use datafusion::functions_aggregate::expr_fn::min;
    let cols = || meta.columns().map(|(c, _)| ident(c)).collect::<Vec<Expr>>();
    let n = parts.len();
    if n == 1 {
        return Ok(parts.into_iter().next().expect("one part").select(cols())?);
    }
    const PLACE: &str = "__part";
    let tagged = |what: &dyn Fn() -> Vec<Expr>, parts: &[DataFrame]| -> Result<DataFrame> {
        let mut all = parts.iter().enumerate().map(|(i, p)| p.clone().select(what().into_iter().chain([lit(i as i64).alias(PLACE)]).collect::<Vec<_>>()));
        let first = all.next().expect("a part")?;
        all.try_fold(first, |a, b| Ok(a.union(b?)?))
    };
    let keys = || meta.key.iter().map(|k| ident(k)).collect::<Vec<Expr>>();
    let of = |t: &str, c: &str| Expr::Column(Column::new(Some(TableReference::bare(t)), c));
    let rows = tagged(&cols, &parts)?.alias("s")?;
    let least = min(ident(PLACE));
    let named = Expr::Column(Column::from_name(least.schema_name().to_string())).alias(PLACE);
    let newest = tagged(&keys, &parts[..n - 1])?.aggregate(keys(), vec![least])?.select(keys().into_iter().chain([named]).collect::<Vec<_>>())?.alias("n")?;
    let on: Vec<Expr> = meta.key.iter().map(|k| of("s", k).eq(of("n", k))).chain([of("n", PLACE).lt(of("s", PLACE))]).collect();
    Ok(rows.join_on(newest, JoinType::LeftAnti, on)?.select(meta.columns().map(|(c, _)| of("s", c)).collect::<Vec<_>>())?)
}

/// `live`'s filter on a frame (its condition parsed as SQL, so "live" keeps one definition).
fn live_frame(meta: &TableMeta, df: DataFrame) -> Result<DataFrame> {
    let w = live(meta);
    match w.strip_prefix(" WHERE ") {
        None => Ok(df),
        Some(cond) => {
            let (state, plan) = df.into_parts();
            let e = state.create_logical_expr(cond, plan.schema())?;
            Ok(DataFrame::new(state, plan).filter(e)?)
        }
    }
}

/// A table's reads under the names SQL knows its columns by (ADR-022): renamed columns aliased
/// from their stored names, dropped ones left out. (Filters still reach the files by their stored
/// names, through the projection: min/max pruning works as before.) A keyed table's `_deleted`
/// is left out too, unless the query names it (`deleted`): reads leave deleted rows out anyway,
/// so `SELECT *` shows the table's own columns.
pub fn named(provider: Arc<dyn TableProvider>, meta: &TableMeta, deleted: bool) -> Result<Arc<dyn TableProvider>> { Ok(Arc::new(named_table(provider, meta, deleted)?)) }

/// `named`, as the read of every row the table has now, which says its FOREIGN KEYs (`links_of`).
fn named_whole(provider: Arc<dyn TableProvider>, meta: &TableMeta, deleted: bool) -> Result<Arc<dyn TableProvider>> {
    let mut table = named_table(provider, meta, deleted)?;
    let schema = table.schema();
    // (one whose rows from before it may break it says nothing of them)
    let links = meta.links().filter(|c| c.is_held_link() && !c.held.unproven).filter_map(|c| {
        let (parent, keys) = c.references.clone()?;
        let columns = c.columns.iter().map(|s| schema.index_of(meta.name_of(s)).ok()).collect::<Option<Vec<_>>>()?;
        Some(crate::linked::Link { columns, parent, keys })
    });
    table.links = (!deleted).then(|| links.collect());
    Ok(Arc::new(table))
}

fn named_table(provider: Arc<dyn TableProvider>, meta: &TableMeta, deleted: bool) -> Result<Table> {
    let hide = !deleted && !meta.key.is_empty() && meta.columns().any(|(c, _)| c == "_deleted");
    // (a view that finishes its answers reads under its query's names already: `finish.rs`, and a
    // view's table is never renamed or dropped a column of)
    let relabeled = meta.relabeled(); // (a column SQL reads as another type than its files hold: `Col::sql_type`)
    if (!meta.mapped() && !hide && !meta.moved() && !relabeled) || meta.finish.is_some() {
        return Ok(Table { read: provider, key: None, links: None });
    }
    // (planned by itself, not as a frame of a session: each holds a copy of the session's whole state, for every table a statement names)
    let plan = datafusion::logical_expr::LogicalPlanBuilder::scan(datafusion::logical_expr::UNNAMED_TABLE, datafusion::datasource::provider_as_source(provider), None)?.build()?;
    let shown = |c: &str| !meta.is_dropped(c) && !(hide && c == "_deleted");
    let sql_type = |c: &str| relabeled.then(|| meta.col(c)?.sql_type.as_deref()).flatten().and_then(|t| crate::answer::dtype(t).ok());
    let plan = crate::answer::renamed(plan, |c| meta.name_of(c).to_string(), shown, sql_type)?;
    let plan = if meta.moved() { crate::answer::reordered(plan, &meta.sql_order())? } else { plan }; // (a column moved: SQL's order)
    // (its key as SQL names it, which each row it reads has alone)
    let key = (meta.merge.is_empty() && !meta.key.is_empty()).then(|| meta.key.iter().map(|k| plan.schema().index_of_column_by_name(None, meta.name_of(k))).collect::<Option<Vec<_>>>()).flatten();
    Ok(Table { read: Arc::new(datafusion::catalog::view::ViewTable::new(plan, None)), key, links: None })
}

/// `name` as `scope` may read it (the session's: `session_for`): as it is for a token or a superuser; for a user
/// granted some tables, `Guarded`. None, as if it weren't there, when it may read none of it and is listing (SHOW TABLES,
/// information_schema: `Scope::sees`, the rule of every listing, `ddl::listed_for`), or doesn't know it is there
/// (`Scope::knows`): a statement naming it is told no such table (42P01), not refused, nor told its columns. The views
/// over it are still planned against it (`unlisted`, `register_views`). `asked`: the statement.
fn guarded(scope: &crate::rights::Scope, name: &str, t: Arc<dyn TableProvider>, listing: bool, asked: &Arc<str>) -> Option<Arc<dyn TableProvider>> {
    if scope.whole() {
        return Some(t);
    }
    if guard_hides(scope, name, listing) {
        if !listing {
            crate::rights::told_unseen(); // (for the audit log: a refusal, `rights::noting`)
        }
        return None;
    }
    let rows = scope.rows(&crate::rights::Privilege::Select, name).map(|sql| crate::row_scan::Rows { sql, told: scope.shows_code() });
    Some(Arc::new(Guarded { inner: t, name: name.to_string(), columns: scope.columns(name), why: None, shown: false, asked: asked.clone(), rows }))
}

/// The table or view `name`, which its reader doesn't know is there (`guarded`), as the views over it are planned against it:
/// a read of it is refused, and says neither its name nor its columns to them.
fn beneath(name: &str, t: Arc<dyn TableProvider>) -> Arc<dyn TableProvider> {
    let why = "permission denied: SELECT on what a view here reads: its reader needs a grant on each table and view it reads (an admin sees which)";
    Arc::new(Guarded { inner: t, name: name.to_string(), columns: None, why: Some(why.to_string()), shown: false, asked: Arc::from(""), rows: None })
}

/// Does `guarded` hide the table `name` from `scope` (a statement or a listing of this caller's)?
fn guard_hides(scope: &crate::rights::Scope, name: &str, listing: bool) -> bool {
    !scope.whole() && !scope.sees(crate::rights::Object::Table(name)) && (listing || !scope.knows(name))
}

/// Does `across` hide the attached lake's table `name` (`ns.t`) from `scope`? `locked`: the lake signs in on its own.
fn across_hides(scope: &crate::rights::Scope, name: &str, listing: bool, locked: &Option<String>) -> bool {
    (locked.is_some() || !scope.sees_named(name)) && (listing || locked.is_none() && !scope.knows_named(name))
}

/// An attached lake's table `name` as `scope` may read it: not at all when that
/// lake signs in on its own (`locked`, why); for a user granted some tables, by grants naming it (`Scope::sees_named`,
/// as every listing: `ddl::listed_for`).
fn across(scope: &crate::rights::Scope, name: &str, t: Arc<dyn TableProvider>, listing: bool, locked: &Option<String>, asked: &Arc<str>) -> Option<Arc<dyn TableProvider>> {
    let columns = match locked {
        Some(_) => None,
        None if scope.whole() => return Some(t),
        None => scope.columns_named(name),
    };
    if across_hides(scope, name, listing, locked) {
        if !listing {
            crate::rights::told_unseen();
        }
        return None; // (as `guarded`: a table it doesn't know is there isn't, for it)
    }
    let rows = scope.rows_named(&crate::rights::Privilege::Select, name).map(|sql| crate::row_scan::Rows { sql, told: scope.shows_code() });
    Some(Arc::new(Guarded { inner: t, name: name.to_string(), columns, why: locked.clone(), shown: false, asked: asked.clone(), rows }))
}

/// A table as a user granted some of it reads it (`users.rs`): planned as the table is, so that a statement naming a
/// column it may not read is refused for that column, not told it isn't there; a scan of such a column is refused, the
/// columns its filters use included, and every scan, if it may read none (or `why` not). The refusal names the columns
/// its asker named (`asked`: the statement as they wrote it, `script::asked`): of `SELECT *` none, nor those a pass wrote
/// where `to_json(t)`, `COLUMNS('…')` or an UPDATE stood, for they may be ones it is shown nowhere, as Postgres names
/// none. `shown`: as a statement that shows its columns sees it (DESCRIBE, SHOW COLUMNS, `information_schema`: `shown`),
/// with only the columns it may read.
#[derive(Debug, Clone)]
struct Guarded {
    inner: Arc<dyn TableProvider>,
    name: String,
    columns: Option<Option<std::collections::HashSet<String>>>,
    why: Option<String>,
    shown: bool,
    asked: Arc<str>,
    rows: Option<crate::row_scan::Rows>, // (its grant's filter on its rows: step 6 piece 5b, `row_scan`)
}

/// What the source of a scan's rows is to the statement's planning (`kept_plans`): its kind, and whether a grant filters its
/// rows, which decides the filters it takes (`Guarded`). None for one whose asker may not read each of its columns, or which is
/// neither a lake's table nor what one is read by.
pub(crate) fn planned_as(p: &dyn TableProvider) -> Option<(std::any::TypeId, bool)> {
    let of = |p: &dyn TableProvider| (p as &dyn std::any::Any).type_id();
    match p.downcast_ref::<Guarded>() {
        Some(g) if g.why.is_none() && !g.shown && g.columns == Some(None) => Some((of(g.inner.as_ref()), g.rows.is_some())),
        Some(_) => None,
        None => Some((of(p), false)),
    }
}

/// The table `scan` reads, where its asker may read only some of its columns, or none: what `told_of` asks. None: every column.
pub fn in_part(scan: &datafusion::logical_expr::TableScan) -> Option<Arc<dyn TableProvider>> {
    let p = datafusion::datasource::source_as_provider(&scan.source).ok()?;
    p.downcast_ref::<Guarded>().is_some_and(|g| !matches!(g.columns, Some(None))).then_some(p)
}

/// May a statement's history name `column` of this table (`in_part`'s; `history::named_columns`)? One its asker may read or
/// named themselves: a `*` is every column in a plan, the rest too.
pub fn told_of(table: &Arc<dyn TableProvider>, column: &str) -> bool { table.downcast_ref::<Guarded>().is_none_or(|g| g.reads(column) || names_column(&g.asked, column)) }

/// Does `sql` name `column` itself: a word of it, not inside a string?
fn names_column(sql: &str, column: &str) -> bool {
    use datafusion::sql::sqlparser::tokenizer::Token;
    let Some(tokens) = crate::text::tokens(sql) else { return false };
    let named = tokens.solid_refs().into_iter().any(|t| match t {
        Token::Word(w) if w.quote_style.is_none() => w.value.eq_ignore_ascii_case(column),
        Token::Word(w) => w.value == column,
        _ => false,
    });
    named
}

#[async_trait::async_trait]
impl TableProvider for Guarded {
    fn schema(&self) -> SchemaRef {
        let all = self.inner.schema();
        match (self.shown, &self.columns) {
            (false, _) | (true, Some(None)) => all,
            (true, these) => {
                let these = these.as_ref().and_then(|c| c.as_ref()); // (none, when it may read none)
                Arc::new(Schema::new_with_metadata(all.fields().iter().filter(|f| these.is_some_and(|c| c.contains(f.name()))).cloned().collect::<Vec<_>>(), all.metadata().clone()))
            }
        }
    }
    fn table_type(&self) -> datafusion::datasource::TableType { self.inner.table_type() }
    fn get_logical_plan(&self) -> Option<std::borrow::Cow<'_, datafusion::logical_expr::LogicalPlan>> { None } // (a view's plan would read around the check)
    fn supports_filters_pushdown(&self, filters: &[&Expr]) -> datafusion::error::Result<Vec<datafusion::logical_expr::TableProviderFilterPushDown>> {
        // (inexact: each filter stays above the scan too, so its columns are in what is scanned; and one that is never
        // true comes to the scan, which then reads nothing. Under a filter on its rows, only one that can't fail on a row
        // the filter hides comes to the scan at all: `row_scan::leakproof`.)
        use datafusion::logical_expr::TableProviderFilterPushDown::{Exact, Inexact, Unsupported};
        let schema = self.inner.schema();
        Ok(self.inner.supports_filters_pushdown(filters)?.into_iter().zip(filters).map(|(p, f)| match p {
            _ if never(f) => Inexact,
            _ if self.rows.is_some() && !crate::row_scan::leakproof(f, &schema) => Unsupported,
            Exact => Inexact,
            p => p,
        }).collect())
    }
    async fn scan(&self, state: &dyn datafusion::catalog::Session, projection: Option<&Vec<usize>>, filters: &[Expr], limit: Option<usize>) -> datafusion::error::Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        let projection = self.checked(projection, filters)?;
        // (a scan kept for its check that reads no rows, `KeepGuarded`: `LIMIT 0`, `WHERE 1=0`, read from no file)
        if limit == Some(0) || filters.iter().any(never) {
            let all = self.inner.schema();
            let schema = match &projection { Some(p) => Arc::new(all.project(p)?), None => all };
            return Ok(Arc::new(datafusion::physical_plan::empty::EmptyExec::new(schema)));
        }
        match &self.rows {
            None => self.inner.scan(state, projection.as_ref(), filters, limit).await,
            Some(rows) => crate::row_scan::scan(state, &self.inner, &self.name, rows, projection, filters, limit).await,
        }
    }
}

impl Guarded {
    /// May a scan read `projection` (of this table's columns as shown) and the columns `filters` name? The inner table's
    /// projection if so; refused as `SELECT` of the columns it may not read if not. Asked as a plan is run (`scan`) and as
    /// it is only described (`described`), so describing a query is refused as running it is.
    fn checked(&self, projection: Option<&Vec<usize>>, filters: &[Expr]) -> datafusion::error::Result<Option<Vec<usize>>> {
        let Some(columns) = &self.columns else { return Err(self.denied(&[])) };
        // (shown: its columns are the ones it may read, by place; the inner table's by name)
        let shown;
        let projection = match self.shown {
            true => {
                let (these, all) = (self.schema(), self.inner.schema());
                let places: Vec<usize> = projection.cloned().unwrap_or_else(|| (0..these.fields().len()).collect());
                // (a statement that also lists columns, reading every column it may read of a table that has more: `SELECT *`
                // as far as this can tell, refused as it is anywhere else, never answered with fewer columns)
                if places.len() == these.fields().len() && these.fields().len() < all.fields().len() {
                    return Err(self.denied(&[]));
                }
                shown = places.iter().map(|&i| all.index_of(these.field(i).name())).collect::<std::result::Result<Vec<usize>, _>>()?;
                Some(&shown)
            }
            false => projection,
        };
        let projection = projection.cloned();
        if let Some(allowed) = columns {
            let schema = self.inner.schema();
            let mut used: Vec<String> = match &projection {
                Some(p) => p.iter().map(|&i| schema.field(i).name().clone()).collect(),
                None => schema.fields().iter().map(|f| f.name().clone()).collect(),
            };
            used.extend(filters.iter().flat_map(|f| f.column_refs()).map(|c| c.name.clone()));
            let mut not: Vec<String> = used.into_iter().filter(|c| !allowed.contains(c)).collect();
            not.sort();
            not.dedup();
            if !not.is_empty() {
                return Err(self.denied(&not));
            }
        }
        Ok(projection)
    }

    /// The refusal of a read of the columns `not`, naming those its asker named.
    fn denied(&self, not: &[String]) -> datafusion::error::DataFusionError {
        let named: Vec<&str> = not.iter().filter(|c| names_column(&self.asked, c)).map(String::as_str).collect();
        let what = if named.is_empty() { String::new() } else { format!(" ({})", named.join(", ")) };
        datafusion::error::DataFusionError::Plan(self.why.clone().unwrap_or_else(|| format!("permission denied: SELECT{what} on {} (GRANT SELECT ON {} TO …)", self.name, self.name)))
    }

    /// May its reader read `column` of it?
    fn reads(&self, column: &str) -> bool { self.columns.as_ref().is_some_and(|c| c.as_ref().is_none_or(|c| c.contains(column))) }
}

/// `e`, which planning a statement in `state` ended in, as its asker is told it (`rights::said_to`). One that names a column
/// of a table its asker may not read, which they didn't name, is that table's refusal: a `*` is every column by then, and
/// DataFusion says which (`column "s.t.pay" must appear in the GROUP BY clause`). What is registered is looked through only
/// here, on an error's way out, and never for a scope that is whole.
pub fn said(state: &SessionState, e: datafusion::error::DataFusionError) -> datafusion::error::DataFusionError {
    let scope = crate::rights::Scope::of_session(state.config());
    let e = crate::rights::said_to(&scope, e);
    if scope.whole() {
        return e;
    }
    let (text, list) = (e.to_string(), state.catalog_list());
    let schemas = list.catalog_names().into_iter().filter_map(|c| list.catalog(&c)).flat_map(|c| c.schema_names().into_iter().filter_map(|s| c.schema(&s)).collect::<Vec<_>>());
    let tables: Vec<Arc<dyn TableProvider>> = schemas.flat_map(|s| s.table_names().into_iter().filter_map(|t| futures::FutureExt::now_or_never(s.table(&t))?.ok()?).collect::<Vec<_>>()).collect();
    let guards: Vec<&Guarded> = tables.iter().filter_map(|t| t.downcast_ref::<Guarded>()).collect();
    let hides = |g: &&&Guarded| {
        g.inner.schema().fields().iter().any(|f| {
            let c = f.name();
            // (by its table's name; by an alias's or none, where no table it may read has one of the name)
            let theirs = crate::rights::says_column(&text, Some(&g.name), c) || crate::rights::says_column(&text, None, c) && !guards.iter().any(|g| g.reads(c));
            // (a word they wrote is theirs to hear, a string's too: `invalid input syntax for type bigint: "pay"`)
            theirs && !g.reads(c) && !crate::rights::names_any(&g.asked, std::slice::from_ref(c))
        })
    };
    let told = guards.iter().find(hides).map(|g| g.denied(&[]));
    told.unwrap_or(e)
}

/// Is `filter` never true: FALSE or NULL, as `WHERE 1=0` is once simplified?
fn never(filter: &Expr) -> bool { matches!(filter, Expr::Literal(datafusion::common::ScalarValue::Boolean(Some(false) | None), _)) }

/// Does `plan` scan a table its reader reads in part or may not read (a `Guarded` one, all of whose columns it may not
/// read)? Its subqueries aren't looked into: a subquery's columns are never an answer's (its parts that are, a join made of
/// an `IN` or `EXISTS`, are the plan's own by the time a rule that empties one runs).
fn reads_guarded(plan: &datafusion::logical_expr::LogicalPlan) -> bool {
    crate::optimize::any_own_step(plan, &mut |node| match node {
        datafusion::logical_expr::LogicalPlan::TableScan(scan) => datafusion::datasource::source_as_provider(&scan.source).ok().is_some_and(|p| p.downcast_ref::<Guarded>().is_some_and(|g| !matches!(g.columns, Some(None)))),
        _ => false,
    })
}

/// One of DataFusion's rules that answers a part of a plan with no rows and no scan (`WHERE 1=0`, `LIMIT 0`, a join on
/// FALSE, a join an empty input empties: `optimize::rules`), kept from a part that reads a table its reader reads in part
/// or may not read. Such a table's columns are checked at its scan (`Guarded::checked`), as a plan runs and as it is only
/// described (`described`), so the part answered with none would name, as its answer's columns, every column of the
/// table and its type (11-09 audit M1: `WHERE 1=0` is the probe JDBC and Spark send). The part keeps its scan, which then
/// reads nothing (`Guarded::scan`). Only a part the rule could answer so is looked into (`empties`): any other, and every
/// part of a plan that reads no such table, is the rule's as before.
#[derive(Debug)]
pub(crate) struct KeepGuarded(pub Arc<dyn datafusion::optimizer::OptimizerRule + Send + Sync>);

impl datafusion::optimizer::OptimizerRule for KeepGuarded {
    fn name(&self) -> &str { self.0.name() }
    fn apply_order(&self) -> Option<datafusion::optimizer::optimizer::ApplyOrder> { self.0.apply_order() }
    fn supports_rewrite(&self) -> bool { true }
    fn rewrite(&self, plan: datafusion::logical_expr::LogicalPlan, config: &dyn datafusion::optimizer::OptimizerConfig) -> datafusion::error::Result<datafusion::common::tree_node::Transformed<datafusion::logical_expr::LogicalPlan>> {
        // (`eliminate_join` rewrites a join and nothing else, the rest of its walk only rebuilds each step as it was: a plan
        // with no join, its subqueries' plans none either, is its own answer: the rule's walk was about 13k instructions a
        // pass on such a plan, its look a fraction of that, step 8)
        if self.0.name() == "eliminate_join" && !crate::optimize::any_step(&plan, &mut |p| matches!(p, datafusion::logical_expr::LogicalPlan::Join(_))) {
            // (where the checks are on, the rule runs anyway and must change nothing: every plan a test makes proves the look.
            // Compared as printed, each step with its columns and their types: the walk also takes an alias's schema from its
            // input again, so one over a DISTINCT in a subquery, a GROUP BY by then, gains its key as a functional
            // dependency, and one over a DISTINCT ON, a `first_value` by then, columns that may be NULL (`;N`), which say
            // nothing the rows don't)
            let printed = |p: &datafusion::logical_expr::LogicalPlan| p.display_indent_schema().to_string().replace(";N", "");
            if crate::env::front_checked() && self.0.rewrite(plan.clone(), config).is_ok_and(|t| t.transformed || printed(&t.data) != printed(&plan)) {
                return datafusion::common::plan_err!("eliminate_join changed a plan with no join: {}", plan.display_indent());
            }
            return Ok(datafusion::common::tree_node::Transformed::no(plan));
        }
        match empties(self.0.name(), &plan) && reads_guarded(&plan) {
            true => Ok(datafusion::common::tree_node::Transformed::no(plan)),
            false => self.0.rewrite(plan, config),
        }
    }
}

/// Could DataFusion's rule `rule` answer `plan` with no scan, as it is given it: `eliminate_filter` a filter that is never
/// true, `eliminate_limit` a `LIMIT 0`, `propagate_empty_relation` a part over an empty one; `eliminate_join`, which walks
/// the plan itself, any plan (it also drops a joined side whose columns nothing reads). The unit test below asks each.
fn empties(rule: &str, plan: &datafusion::logical_expr::LogicalPlan) -> bool {
    use datafusion::logical_expr::{FetchType, LogicalPlan};
    match rule {
        "eliminate_filter" => matches!(plan, LogicalPlan::Filter(f) if never(&f.predicate)),
        "eliminate_limit" => matches!(plan, LogicalPlan::Limit(l) if matches!(l.get_fetch_type(), Ok(FetchType::Literal(Some(0))))),
        "propagate_empty_relation" => plan.inputs().iter().any(|i| matches!(i, LogicalPlan::EmptyRelation(_))),
        _ => true,
    }
}

/// A lake's table as clients list it (`information_schema.tables`, the shell's `.tables`, the
/// console): a `BASE TABLE`, though it is planned as the query over its files and log it is (every
/// call is `read`'s, its plan included), with the places of its key's columns (`key_of`) and its FOREIGN KEYs (`links_of`).
#[derive(Debug)]
pub struct Table {
    pub read: Arc<dyn TableProvider>,
    key: Option<Vec<usize>>,
    links: Option<Vec<crate::linked::Link>>,
}

/// The places of the columns of a lake's table that tell its rows apart, its key, under the wrapper a session may put around it.
pub(crate) fn key_of(p: &dyn TableProvider) -> Option<Vec<usize>> {
    match p.downcast_ref::<Guarded>() {
        Some(g) => key_of(g.inner.as_ref()),
        None => p.downcast_ref::<Table>()?.key.clone(),
    }
}

/// The FOREIGN KEYs Pondra enforces of a lake's table whose every row `p` reads, as the catalog has it now; None where it may read
/// fewer (a grant's filter on its rows), or others (a transaction's own, another version's).
pub(crate) fn links_of(p: &dyn TableProvider) -> Option<&[crate::linked::Link]> {
    match p.downcast_ref::<Guarded>() {
        Some(g) if g.rows.is_some() || g.why.is_some() => None,
        Some(g) => links_of(g.inner.as_ref()),
        None => p.downcast_ref::<Table>()?.links.as_deref(),
    }
}

#[async_trait::async_trait]
impl TableProvider for Table {
    fn schema(&self) -> SchemaRef { self.read.schema() }
    fn table_type(&self) -> datafusion::datasource::TableType { datafusion::datasource::TableType::Base }
    fn constraints(&self) -> Option<&datafusion::common::Constraints> { self.read.constraints() }
    fn get_logical_plan(&self) -> Option<std::borrow::Cow<'_, datafusion::logical_expr::LogicalPlan>> { self.read.get_logical_plan() }
    fn get_column_default(&self, column: &str) -> Option<&Expr> { self.read.get_column_default(column) }
    fn statistics(&self) -> Option<datafusion::common::Statistics> { self.read.statistics() }
    fn supports_filters_pushdown(&self, filters: &[&Expr]) -> datafusion::error::Result<Vec<datafusion::logical_expr::TableProviderFilterPushDown>> {
        self.read.supports_filters_pushdown(filters)
    }
    async fn scan(&self, state: &dyn datafusion::catalog::Session, projection: Option<&Vec<usize>>, filters: &[Expr], limit: Option<usize>) -> datafusion::error::Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        self.read.scan(state, projection, filters, limit).await
    }
}

/// Is a table one of the lake's own append tables as a query reads it (`Pruned`), under the wrappers a session puts
/// around it (`Guarded`, `Table`)?
pub(crate) fn lakes_own(p: &dyn TableProvider) -> bool {
    if let Some(g) = p.downcast_ref::<Guarded>() {
        return lakes_own(g.inner.as_ref());
    }
    if let Some(t) = p.downcast_ref::<Table>() {
        return lakes_own(t.read.as_ref());
    }
    p.is::<Pruned>()
}

/// Does a text name a keyed table's `_deleted`, as a word (a column named `dbt_is_deleted` isn't it: dbt's snapshots write
/// one)? For an error's text (`App::query`); a statement's is its names (`mentioned::columns`).
pub fn names_deleted(text: &str) -> bool { text.to_lowercase().split(|c: char| !(c.is_alphanumeric() || c == '_')).any(|w| w == "_deleted") }

/// A table as its users see it: append tables as files + log; keyed tables their current rows.
/// A table as a statement reads it (`table_view`); in a REPEATABLE READ transaction (`held`: its snapshot) one whose files
/// took rows of a commit after the snapshot (a tier round or a file commit since: `rows_at`) or let go of rows it had then
/// (a purge since) as it was at the snapshot (`past::in_snapshot`): its files read now, with the log to the snapshot, would
/// show those commits' rows. READ COMMITTED reads the newest of them, which its statement may (ADR-067 §3). A kept table (`kept_by`)
/// never takes the past (`in_snapshot` would read Pondra's stamps): under REPEATABLE READ it reads its current metadata, as it
/// is now, until its versions are kept too (I9b's decision: piece 11).
#[allow(clippy::too_many_arguments)]
async fn table_read(lake: &Lake, ctx: &SessionContext, name: &str, meta: &Arc<TableMeta>, sys: bool, upto: Option<u64>, held: Option<u64>, scope: &crate::rights::Scope) -> Result<Arc<dyn TableProvider>> {
    if let (Some(_), Some(f)) = (held, meta.kept_by()) {
        // (said, not only here, until its versions are kept too: I9b's piece 11, 12-13 audit L13)
        crate::routines::heard(crate::answer::Notice::notice(crate::store::TableMeta::kept_elsewhere(name, f, "this transaction reads it as it is now, not as of its snapshot (REPEATABLE READ)").to_string()));
    }
    match held.filter(|n| meta.kept_by().is_none() && (meta.rows_at > *n || meta.purged() > *n)) {
        Some(n) => crate::past::in_snapshot(lake, ctx, name, meta, n, sys, scope).await,
        None => table_view(lake, ctx, name, meta, sys, upto, scope).await,
    }
}

/// `sys`: with its system columns (`sys::with_sys`). `upto`: the log only that far (a distributed query reads every
/// node's copy at one snapshot).
pub async fn table_view(lake: &Lake, ctx: &SessionContext, name: &str, meta: &Arc<TableMeta>, sys: bool, upto: Option<u64>, scope: &crate::rights::Scope) -> Result<Arc<dyn TableProvider>> {
    let resolved;
    let (meta, sys) = match meta.kept_by() {
        None => (meta, sys),
        Some(_) => {
            resolved = crate::table_formats::current(lake, name, meta, scope).await?;
            (&resolved, false) // (I9b: no system columns, no log)
        }
    };
    let facts = match meta.key.is_empty() || crate::newest::reads(lake, meta) {
        true => Some(facts(lake, meta, sys).await?), // (kept for every query that plans this version of the table)
        false => None,
    };
    view(lake, ctx, name, meta, sys, facts, upto, None, scope).await
}

/// An append table whose `$deleted` is known, read as `table_view` reads one with its system columns: its rows in the log under `name`
/// to `upto`, and its changed rows' old versions from `deleted`: `stands`', or the one kept with a table set aside (a replaced one,
/// `past::was`), not the catalog's `{name}$deleted` (another table's now, or none).
pub async fn aside_view(lake: &Lake, name: &str, meta: &Arc<TableMeta>, deleted: Option<Arc<TableMeta>>, upto: Option<u64>, scope: &crate::rights::Scope) -> Result<Arc<dyn TableProvider>> {
    let facts = facts(lake, meta, true).await?;
    let meta = Arc::new(crate::sys::with_sys(meta));
    let logged = mostly_logged(lake, name, &meta, &facts, upto).await?;
    Ok(Arc::new(Pruned { lake: lake.arc(), name: name.into(), meta, facts, manifests: None, upto, at: upto, share: None, range: None, own: Default::default(), scope: scope.clone(), deleted, splits: None, logged }))
}

/// `table_view` for a meta that is not the catalog's, or not one a query keeps (an ext table's, a copy made for the
/// call): its facts are worked out for this call and not kept. `known`: `view`'s.
pub async fn table_view_once(lake: &Lake, ctx: &SessionContext, name: &str, meta: Arc<TableMeta>, upto: Option<u64>, known: Option<Option<Arc<TableMeta>>>, scope: &crate::rights::Scope) -> Result<Arc<dyn TableProvider>> {
    let facts = match meta.key.is_empty() || crate::newest::reads(lake, &meta) {
        true => Some(Arc::new(facts_once(lake, &meta, false).await?)),
        false => None,
    };
    view(lake, ctx, name, &meta, false, facts, upto, known, scope).await
}

/// A table's view, over its facts (an append table's, or those of a keyed one read as one scan). `known`: an append table's `$deleted` where its reader has
/// it (a slice's, from its coordinator: `spmd::Stood`); None: asked here (`stands`).
/// (Boxed where it is made, step 16: one copy of its body in the program, not one in each codegen unit that awaits it.)
#[allow(clippy::too_many_arguments)]
fn view<'a>(lake: &'a Lake, ctx: &'a SessionContext, name: &'a str, meta: &'a Arc<TableMeta>, sys: bool, facts: Option<Arc<Facts>>, upto: Option<u64>, known: Option<Option<Arc<TableMeta>>>, scope: &'a crate::rights::Scope) -> futures::future::BoxFuture<'a, Result<Arc<dyn TableProvider>>> {
    Box::pin(view_body(lake, ctx, name, meta, sys, facts, upto, known, scope))
}

/// `view`'s body, as its box polls it.
#[allow(clippy::too_many_arguments)]
async fn view_body(lake: &Lake, ctx: &SessionContext, name: &str, meta: &Arc<TableMeta>, sys: bool, facts: Option<Arc<Facts>>, upto: Option<u64>, known: Option<Option<Arc<TableMeta>>>, scope: &crate::rights::Scope) -> Result<Arc<dyn TableProvider>> {
    let meta = match sys {
        true => Arc::new(crate::sys::with_sys(meta)), // (a copy only when the query names system columns)
        false => meta.clone(),
    };
    if !meta.key.is_empty() && meta.merge.is_empty() && meta.order.is_none() {
        return upsert_view(lake, ctx, name, &meta, facts, upto, scope).await; // (by event time: every source's rows grouped by key, below)
    }
    if let Some(facts) = facts.clone().filter(|_| !meta.merge.is_empty()) {
        let (aux, rows) = (lake.session(), crate::newest::Newest::of(lake, name, &meta.reading(), facts, upto).await?);
        let current = live_frame(&meta, aux.read_table(Arc::new(crate::combined::Combined::of(rows, &aux)?))?)?;
        return match &meta.finish {
            None => Ok(current.into_view()),
            Some(f) => crate::finish::finished(&aux, current, f).await,
        };
    }
    if let Some(facts) = facts {
        let upto = Some(upto.unwrap_or_else(|| lake.visible())); // (its log's end first, then whether the name is its still up to there)
        let deleted = match known {
            Some(known) => known,
            None => stands(lake, name, &meta).await?,
        };
        let logged = mostly_logged(lake, name, &meta, &facts, upto).await?;
        return Ok(Arc::new(Pruned { lake: lake.arc(), name: name.into(), meta, facts, manifests: None, upto, at: upto, share: None, range: None, own: Default::default(), scope: scope.clone(), deleted, splits: None, logged }));
    }
    let (tail, files) = sources(lake, ctx, name, &meta, upto, false, scope).await?;
    let logged = tail.is_some(); // (rows in the log after its files: the mark of a table with none stays where it was, `tier::expire`)
    let df = match tail.into_iter().chain(files).reduce(|a, b| a.union(b).expect("same schema")) {
        Some(df) => df,
        None => empty(ctx, &meta)?,
    };
    let aux = lake.session();
    aux.register_table("__raw", df.into_view())?;
    let current = aux.sql(&current_sql(&meta, "__raw", logged)).await?;
    match &meta.finish {
        None => Ok(current.into_view()),
        Some(f) => crate::finish::finished(&aux, current, f).await, // (avg, HAVING, …: worked out as it is read)
    }
}

/// The materialized views' parts a query reads (`"parts:<view>"`, `finish::PARTS`), by name: sorted, each once.
fn parts_names(sql: &str) -> Vec<String> {
    // (a quote inside the name is printed doubled, `"parts:a""b"`: the name is `parts:a"b`, as the SQL's identifier reads)
    static NAMES: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| regex::Regex::new(r#""(parts:(?:[^"]|"")+)""#).expect("a regex"));
    let mut out: Vec<String> = NAMES.captures_iter(sql).map(|c| c[1].replace("\"\"", "\"")).collect();
    out.sort();
    out.dedup();
    out
}

/// A materialized view's parts (M8c, `measures::from_rows`): its table's merged partial rows as they are, not finished. For a
/// whole grant only, and outside a transaction, whose writes the rows don't hold.
async fn parts_table(lake: &Lake, ctx: &SessionContext, name: &str, upto: Option<u64>, scope: &crate::rights::Scope) -> Result<Arc<dyn TableProvider>> {
    let local = name.strip_prefix(crate::finish::PARTS).unwrap_or(name);
    if !scope.whole() {
        return Err(crate::codes::coded("42501", "permission denied: a view's parts are read for a whole grant only"));
    }
    if crate::txn::open() {
        return Err(crate::codes::coded("0A000", "a view's parts are not read in a transaction"));
    }
    let meta = match lake.cat.meta(&crate::store::table_key(local)).await? {
        Some(m) if !m.merge.is_empty() => m,
        _ => return Err(crate::codes::coded("42P01", format!("no materialized view {local}"))),
    };
    let mut parts = (*meta).clone();
    parts.finish = None; // (the partial rows, not the answers)
    view(lake, ctx, local, &Arc::new(parts), false, None, upto, None, scope).await
}

/// What a version of an append table gives every query that plans it, worked out once (`facts`): its read schema, its
/// manifests, the ranges of its whole contents, its statistics (`Pruned::sized`) and what `hot::known` makes of them.
pub struct Facts {
    pub schema: SchemaRef,
    pub manifests: Vec<crate::manifest::Manifest>,
    pub ranges: crate::manifest::Values,
    pub count: datafusion::common::Statistics,
    pub known: Arc<std::collections::HashMap<String, crate::hot::Known>>,
}

/// Each append table version's `Facts`, by the address of its parsed entry and whether its system columns are in. A key is
/// a hit only while its `Weak` upgrades to the same `Arc`: the `Weak` holds the allocation, so no other entry takes its
/// address while it is held, and a changed entry is never this one (`Arc::make_mut`, `Arc::try_unwrap` and
/// `Arc::unwrap_or_clone` either give it a new allocation or cut the `Weak` off). At most 256 entries, and at most
/// `FACTS_BYTES` of manifests (`facts_bytes`: a big lake's manifest lists are what this keeps): on insert the entries
/// whose entry is gone leave, and the least recently used go until the new one fits, and a version bigger than the
/// whole budget is not kept. Each tiering round makes a new version, and a dead one's manifests must not wait for 256 newer.
struct FactsMemo {
    by_key: crate::ledger::ByteLru<(usize, bool), Kept>, // (each charged its manifests' bytes: `facts_bytes`)
}

impl Default for FactsMemo {
    fn default() -> Self { FactsMemo { by_key: crate::ledger::ByteLru::new(FACTS_BYTES).with_count(FACTS_ENTRIES) } }
}

/// One version's entry in `FactsMemo`: its `Weak` and its facts.
struct Kept {
    held: std::sync::Weak<TableMeta>,
    facts: Arc<Facts>,
}

/// Versions kept at once, and the manifests' bytes they may hold together, per lake (`cache_bytes{cache="facts"}`).
const FACTS_ENTRIES: usize = 256;
const FACTS_BYTES: usize = 64 << 20;

/// What a version's facts count against `FACTS_BYTES`: each manifest by its path and its statistics (as JSON), and 128 bytes
/// for the record itself. A list of ten thousand manifests counts its ten thousand records, not only the first few.
fn facts_bytes(facts: &Facts) -> usize {
    facts.manifests.iter().map(|m| 128 + m.path.len() + crate::store::json(&m.stats).len() + crate::store::json(&m.bounds).len()).sum()
}

impl FactsMemo {
    fn get(&mut self, meta: &Arc<TableMeta>, sys: bool) -> Option<Arc<Facts>> {
        let kept = self.by_key.get(&(Arc::as_ptr(meta) as usize, sys))?;
        let same = kept.held.upgrade().is_some_and(|m| Arc::ptr_eq(&m, meta));
        same.then(|| kept.facts.clone())
    }

    /// Keeps a version's facts in place of its older ones (a version bigger than the whole budget is planned without the
    /// memo: `ByteLru::put` keeps none past its bound).
    fn put(&mut self, meta: &Arc<TableMeta>, sys: bool, facts: &Arc<Facts>) {
        let _ = self.by_key.retain(|_, k| k.held.strong_count() > 0);
        let kept = Kept { held: Arc::downgrade(meta), facts: facts.clone() };
        let _ = self.by_key.put((Arc::as_ptr(meta) as usize, sys), kept, facts_bytes(facts));
    }
}

/// The planning facts a lake's queries worked out (its state, `lake_state.rs`), as its line counts them
/// (`cache_bytes{cache="facts"}`): the least recently planned versions give their manifests back first.
pub struct FactsKept(std::sync::Mutex<FactsMemo>);

impl crate::lake_state::LakeState for FactsKept {
    const NAME: &'static str = "facts";
    const ABOUT: &'static str = "the planning facts of its append tables' versions its queries planned, by version";

    fn make() -> Self { FactsKept(Default::default()) }

    fn cache(self: Arc<Self>) -> Option<Arc<dyn crate::ledger::Charged>> { Some(self) }
}

impl crate::ledger::Charged for FactsKept {
    fn held(&self) -> usize { self.0.lock().unwrap_or_else(|e| e.into_inner()).by_key.bytes() }

    fn give_back(&self, bytes: usize) -> usize { crate::ledger::give_back_from(&self.0, |m| &mut m.by_key, bytes) }

    fn gives_back(&self) -> bool { true }
}

/// A table version's `Facts` as its queries plan it, kept per version of its entry (`FactsMemo`) in its lake's
/// state: a table that has not changed is planned from the same facts by every query.
pub async fn facts(lake: &Lake, meta: &Arc<TableMeta>, sys: bool) -> Result<Arc<Facts>> {
    let kept = lake.state::<FactsKept>().ok();
    if let Some(facts) = kept.as_ref().and_then(|k| k.0.lock().unwrap_or_else(|e| e.into_inner()).get(meta, sys)) {
        return Ok(facts);
    }
    let facts = Arc::new(facts_once(lake, meta, sys).await?);
    if let Some(k) = kept {
        k.0.lock().unwrap_or_else(|e| e.into_inner()).put(meta, sys, &facts);
    }
    Ok(facts)
}

/// `facts` worked out for this call (`sys`: with the system columns, as `sys::with_sys` gives them).
pub async fn facts_once(lake: &Lake, meta: &TableMeta, sys: bool) -> Result<Facts> {
    // (marked as the table's own read is: `doc['k']` and `doc.k` on a JSON column plan from the mark, `TableMeta::read_schema`)
    let schema = match sys {
        true => crate::sys::with_sys(meta).read_schema()?,
        false => meta.read_schema()?,
    };
    let manifests = crate::manifest::list(lake, meta).await?;
    let ranges = crate::manifest::ranges(&manifests, &meta.files, &schema);
    let statistics = count(meta, &schema, &ranges, None);
    let known = Arc::new(crate::hot::known(&statistics, &schema));
    Ok(Facts { schema, manifests, ranges, count: statistics, known })
}

/// A table's statistics for planning (`Pruned::sized`): its rows and bytes (a slice's `share`, else the entry's: its
/// sealed manifests' totals and its files'), and each column's range and distinct values (`sketch.rs`, no more than its
/// range or its rows could hold).
fn count(meta: &TableMeta, schema: &SchemaRef, ranges: &crate::manifest::Values, share: Option<(u64, u64)>) -> datafusion::common::Statistics {
    use datafusion::common::stats::Precision;
    let (rows, bytes) = share.unwrap_or_else(|| {
        let sealed = meta.sealed.clone().unwrap_or_default();
        let (rows, bytes) = meta.files.iter().fold((0, 0), |(r, b), f| (r + f.rows, b + f.bytes));
        (sealed.rows + rows, sealed.bytes + bytes)
    });
    let mut stats = datafusion::common::Statistics::new_unknown(schema);
    (stats.num_rows, stats.total_byte_size) = (Precision::Inexact(rows as usize), Precision::Inexact(bytes as usize));
    for (i, f) in schema.fields().iter().enumerate() {
        let range = ranges.get(f.name()).cloned();
        // Distinct values: what the table's sketch saw (`sketch.rs`), no more than its range could hold, nor than its rows.
        let sketched = meta.sketch.get(f.name()).and_then(|s| crate::sketch::estimate(s));
        if let Some(n) = crate::sketch::distinct(sketched, range.as_ref().map(|(lo, hi)| (lo, hi)), rows) {
            stats.column_statistics[i].distinct_count = Precision::Inexact(n);
        }
        if let Some((lo, hi)) = range {
            (stats.column_statistics[i].min_value, stats.column_statistics[i].max_value) = (Precision::Inexact(lo), Precision::Inexact(hi));
        }
    }
    stats
}

/// An append table (or a distributed query's slice of one) that picks its files per query: those
/// whose min/max can match the query's filters, from its inline files and, through the manifest
/// list, its sealed ones (`manifest.rs`). Plus the log tail, which always counts.
pub struct Pruned {
    pub lake: Arc<Lake>,
    pub name: String,
    pub meta: Arc<TableMeta>,
    pub facts: Arc<Facts>,                                  // the whole table's: its schema, manifests, ranges and statistics (`facts`)
    pub manifests: Option<Vec<crate::manifest::Manifest>>, // a slice's share; None: the table's list (in `facts`)
    pub upto: Option<u64>,                                  // the log up to this segment
    pub at: Option<u64>,                                    // the commit the query reads as of (a slice: its coordinator's; None: the latest)
    pub share: Option<(u64, u64)>, // a distributed query's slice of it, and the whole table's (rows, bytes)
    pub range: Option<crate::ranges::Range>, // a distributed query's slice by a key's range: only its rows
    pub own: std::sync::OnceLock<(datafusion::common::Statistics, Arc<std::collections::HashMap<String, crate::hot::Known>>)>, // a slice's own, worked out once (`sized`)
    pub scope: crate::rights::Scope, // whom it is planned for: the external files a scan reads are theirs to read (`ext`)
    pub deleted: Option<Arc<TableMeta>>, // its `{t}$deleted` as it was planned (`stands`); None: no row of it changed. The scan looks nothing up by name
    pub splits: Option<Vec<crate::table_formats::Split>>, // a spread query's share of its files, by split (11.9); None: its files whole
    pub logged: bool, // its rows are mostly in the log (`mostly_logged`): `statistics` can't tell its size
}

/// Has a table more rows in the log, up to segment `upto`, than in its files? What its entry says is then of the few: neither how
/// many it has nor which of its columns hold few values. (Told by the log and the entry alone, so every node of a spread query
/// says the same. A table with `FILED` rows in files, as nearly any big one has, is told by those, and costs no look; nor does one the log doesn't name, or with no file.)
pub(crate) async fn mostly_logged(lake: &Lake, name: &str, meta: &TableMeta, facts: &Facts, upto: Option<u64>) -> Result<bool> {
    const FILED: u64 = 100_000;
    let filed = facts.count.num_rows.get_value().map_or(0, |n| *n as u64);
    if filed >= FILED || meta.ext.is_some() {
        return Ok(false);
    }
    let upto = upto.unwrap_or_else(|| lake.visible());
    match lake.cat.named_in_log(name, meta.tiered, upto) {
        Some(false) => return Ok(false),
        Some(true) if filed == 0 => return Ok(true),
        _ => {}
    }
    let segments = lake.cat.segments_naming(name, meta.tiered, &crate::store::seg_key(upto.saturating_add(1))).await?;
    let logged: u64 = segments.iter().filter_map(|(_, s)| s.parts.get(name)).flatten().map(|part| part.2).sum();
    Ok(logged > filed)
}

impl std::fmt::Debug for Pruned {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { write!(f, "Pruned({})", self.name) }
}

impl Pruned {
    /// Its share of its files by byte ranges (`splits`), by each file's path, for the reader of its files: another engine's
    /// (`scan::read`), or the lake's own (`hot::HotFiles`, `files_once`). None: its files whole.
    fn cuts(&self) -> Option<Arc<crate::scan::Ranges>> {
        let by = self.splits.iter().flatten().filter_map(|s| s.range.map(|r| (s.file.path.clone(), r))).fold(std::collections::HashMap::<String, Vec<(u64, u64)>>::new(), |mut by, (path, r)| {
            by.entry(path).or_default().push(r);
            by
        });
        (!by.is_empty()).then(|| Arc::new(crate::scan::Ranges { by, read: Default::default() }))
    }

    /// The statistics a scan plans with, and `hot::known` of them: the whole table's (from `facts`) for a scan of all of it;
    /// a slice's own, its rows the whole table's (`share`), worked out once here (the join order asks for them per input it costs).
    fn sized(&self) -> (datafusion::common::Statistics, Arc<std::collections::HashMap<String, crate::hot::Known>>) {
        match self.share {
            None => (self.facts.count.clone(), self.facts.known.clone()),
            Some(_) => self.own.get_or_init(|| {
                let stats = count(&self.meta, &self.facts.schema, &self.facts.ranges, self.share);
                let known = Arc::new(crate::hot::known(&stats, &self.facts.schema));
                (stats, known)
            }).clone(),
        }
    }

    /// A slice by a key's ranges: its files whose rows are all its own, and those that a cut goes through, which hold others' too.
    fn sifted(&self, files: Vec<DataFile>) -> (Vec<DataFile>, Vec<DataFile>) {
        let key = self.range.as_ref().and_then(|r| Some((r, self.facts.schema.field_with_name(&r.column).ok()?.data_type())));
        files.into_iter().partition(|f| key.is_some_and(|(r, t)| r.holds(f, t)))
    }

    /// Any other table's rows, planned as a query of their own: the statement's still (`asked`, its session's), by what its scans found
    /// held (`hot::Seen`), and with a part for each of its files where it wants them apart (`file_parts::Apart`).
    async fn planned(&self, meta: &TableMeta, range: Option<Expr>, projection: &[usize], upto: Option<u64>, scope: &crate::rights::Scope, asked: &datafusion::prelude::SessionConfig) -> datafusion::error::Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        let e = |e: anyhow::Error| datafusion::error::DataFusionError::External(e.into());
        let ctx = self.lake.session();
        // (a share of its files by range: given to the reader of its files, `scan::Ranges`)
        let ranges = self.cuts();
        if let Some(r) = &ranges {
            ctx.state_ref().write().config_mut().set_extension(r.clone());
        }
        ctx.state_ref().write().config_mut().set_extension(self.sized().1); // (`known_in`)
        if let Some(seen) = asked.get_extension::<crate::hot::Seen>() {
            ctx.state_ref().write().config_mut().set_extension(seen);
        }
        if let Some(files) = asked.get_extension::<crate::file_parts::Apart>() {
            crate::file_parts::apart(&ctx, *files);
        }
        let df = match &self.deleted {
            Some(deleted) => current(&self.lake, &ctx, &self.name, meta, upto, self.at, deleted, scope).await.map_err(e)?,
            None => raw(&self.lake, &ctx, &self.name, meta, upto, true, scope).await.map_err(e)?,
        };
        let df = match range {
            Some(r) => df.filter(r)?, // (reaches the Parquet reader: row groups outside it are skipped)
            None => df,
        };
        let df = df.select_columns(&projection.iter().map(|&i| self.facts.schema.field(i).name().as_str()).collect::<Vec<_>>())?;
        let plan = df.create_physical_plan().await?;
        if ranges.is_some_and(|r| !r.read.load(std::sync::atomic::Ordering::Relaxed)) {
            // (its files were read by a reader that reads them whole: every member would read all of each)
            return Err(datafusion::error::DataFusionError::Internal(format!("{}: a share of its files by range reached a scan that reads them whole", self.name)));
        }
        Ok(plan)
    }
}

#[async_trait::async_trait]
impl TableProvider for Pruned {
    fn schema(&self) -> SchemaRef { self.facts.schema.clone() }
    fn table_type(&self) -> datafusion::datasource::TableType { datafusion::datasource::TableType::Base }

    fn supports_filters_pushdown(&self, filters: &[&Expr]) -> datafusion::error::Result<Vec<datafusion::logical_expr::TableProviderFilterPushDown>> {
        Ok(vec![datafusion::logical_expr::TableProviderFilterPushDown::Inexact; filters.len()]) // (they choose files; rows are filtered above)
    }

    /// How big the table is, from what the catalog already knows: its files' row counts and bytes,
    /// plus the sealed manifests' totals (`manifest.rs`), without opening a single footer. A
    /// distributed query's slice reports the whole table (`share`), so every node orders its joins
    /// alike. The log tail isn't counted — it is bounded by a tiering round, and this is for
    /// choosing a join order (`optimize::JoinOrder`), not for counting rows. But a table whose rows are mostly there is
    /// told as unknown, not as empty: an order chosen by its no rows joined 300,000 customers to every supplier of their
    /// nation, 235 million rows, before the lines they were to meet.
    fn statistics(&self) -> Option<datafusion::common::Statistics> {
        (!self.logged).then(|| self.sized().0)
    }

    async fn scan(&self, state: &dyn datafusion::catalog::Session, projection: Option<&Vec<usize>>, filters: &[Expr], _: Option<usize>) -> datafusion::error::Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        let e = |e: anyhow::Error| datafusion::error::DataFusionError::External(e.into());
        let range = match &self.range {
            Some(r) => Some(r.expr(self.facts.schema.field_with_name(&r.column)?.data_type()).map_err(e)?),
            None => None,
        };
        let filters: Vec<Expr> = filters.iter().cloned().chain(range.clone()).collect();
        let listed = self.manifests.as_deref().unwrap_or(self.facts.manifests.as_slice());
        let files = crate::manifest::pruned(&self.lake, &self.meta, Some(listed), &filters, &self.facts.schema).await.map_err(e)?;
        let all: Vec<usize> = (0..self.facts.schema.fields().len()).collect();
        let asked = projection.unwrap_or(&all);
        let entry = |files| { let mut entry = (*self.meta).clone(); entry.files = files; entry.sealed = None; entry };
        let plain = async |files, upto| plain_scan(&self.lake, state, &self.name, &self.meta, files, upto, projection, &filters, self.sized().1, self.cuts()).await.map_err(e);
        let plan = match (self.deleted.is_none() && self.meta.key.is_empty() && self.meta.ext.is_none() && crate::hot::of(&self.lake).on(), range) {
            (true, None) => plain(files, self.upto).await?,
            // (nothing is sifted out of the files that are all its own: only out of those a cut goes through, and of the log)
            (true, Some(range)) => {
                let (own, cut) = self.sifted(files);
                let logged = || self.upto.is_none_or(|upto| upto > self.meta.tiered && self.lake.cat.named_in_log(&self.name, self.meta.tiered, upto) != Some(false));
                let mut parts = vec![];
                if !cut.is_empty() || logged() {
                    parts.push(self.planned(&entry(cut), Some(range), asked, self.upto, &self.scope, state.config()).await?);
                }
                if !own.is_empty() || parts.is_empty() {
                    parts.push(plain(own, Some(self.meta.tiered)).await?);
                }
                datafusion::physical_plan::union::UnionExec::try_new(parts)?
            }
            (false, range) => self.planned(&entry(files), range, asked, self.upto, &self.scope, state.config()).await?,
        };
        let Some((rows, _)) = self.share else { return Ok(plan) };
        // (with each column's distinct values and range, from the catalog: an aggregate over a
        // slice then knows it puts out a few groups, not a row per row — `guard.rs` weighs that)
        let stats = self.sized().0;
        let columns = Some(asked.iter().map(|&i| stats.column_statistics[i].clone()).collect());
        Ok(Arc::new(crate::spmd::ShareExec::new(plan, &self.name, rows, self.range.as_ref().map(|r| r.column.clone()), columns)?))
    }
}

/// Keyed tables as their users see them. Upsert tables: the latest row per key, without deleted
/// rows (a true `_deleted` column). Merge tables: each key's rows combined by their merge
/// functions. `sorted` orders by key, so a file prunes well on key lookups (used when writing
/// files) — after the table's `cluster_by` column, if it has one. `keep_deleted` leaves delete markers in: an intermediate file still has to shadow what
/// older files hold for that key; a full compaction drops them.
pub fn latest_sql(meta: &TableMeta, raw_table: &str, sorted: bool, keep_deleted: bool) -> String {
    debug_assert!(!meta.key.is_empty(), "latest_sql needs a key: an append table has no versions");
    let rt = crate::text::quoted(raw_table);
    let q = |c: &str| crate::text::quoted(c);
    let key = meta.key.iter().map(|k| q(k)).collect::<Vec<_>>().join(", ");
    let order = match (sorted, meta.cluster.len()) {
        (true, 0 | 1) => format!(" ORDER BY {}", meta.cluster.iter().chain(&meta.key).map(|k| q(k)).collect::<Vec<_>>().join(", ")),
        _ => String::new(), // (two or more cluster_by columns: a Hilbert curve's order, `tier::in_order`)
    };
    if !meta.merge.is_empty() {
        let cols = meta.columns().filter(|(c, _)| *c != RESET).map(|(c, t)| match meta.merge.get(c) {
            Some(k) => format!("{} AS {}", crate::finish::merged(k, &q(c), t), q(c)),
            None => q(c),
        });
        let live = if keep_deleted { String::new() } else { live(meta) }; // (windows past their TTL drop out; emptied groups too)
        if !meta.resets {
            return format!("SELECT * FROM (SELECT {} FROM {rt} GROUP BY {key}){live}{order}", cols.collect::<Vec<_>>().join(", "));
        }
        // Markers (`_reset`, `views::rework`): a key's newest leaves out its rows up to that commit, and itself; a fold or a
        // merge that keeps markers (`keep_deleted`) keeps it beside the row of what is past it, to leave out what older
        // files hold.
        // (each in brackets: the parser reads all that follows `IS NOT DISTINCT FROM` as its right side, ANDs too)
        let on = meta.key.iter().map(|k| format!("(r.{} IS NOT DISTINCT FROM z.{})", q(k), q(k))).collect::<Vec<_>>().join(" AND ");
        let newest = format!("SELECT {key}, max({r}) AS \"__reset\" FROM {rt} WHERE {r} IS NOT NULL GROUP BY {key}", r = q(RESET));
        // (a place's commit (`log::ord`) is shifted out, not divided: `/` over a place is a decimal, which a cast rounds up past a
        // commit's 8,388,608th row)
        let past = format!("r.{r} IS NULL AND (z.\"__reset\" IS NULL OR CAST((r.\"_ord\" >> {}) AS BIGINT) > z.\"__reset\")", crate::log::ORD_BITS, r = q(RESET));
        let rows = format!("SELECT r.* FROM {rt} r LEFT JOIN ({newest}) z ON {on} WHERE {}", match keep_deleted {
            true => format!("({past}) OR r.{r} = z.\"__reset\"", r = q(RESET)),
            false => past,
        });
        let (marker, by) = match keep_deleted {
            true => (format!(", max({r}) AS {r}", r = q(RESET)), format!(", {} IS NULL", q(RESET))),
            false => (String::new(), String::new()),
        };
        return format!("SELECT * FROM (SELECT {}{marker} FROM ({rows}) GROUP BY {key}{by}){live}{order}", cols.collect::<Vec<_>>().join(", "));
    }
    let out = meta.columns().map(|(c, _)| q(c)).collect::<Vec<_>>().join(", ");
    let deleted = if keep_deleted { String::new() } else { live(meta) }; // (a partial merge keeps markers and expired rows)
    if let Some(o) = &meta.order {
        // By event time: each key's greatest `order_by`, then the last to come among rows that tie
        // on it — two hash aggregates and two hash joins (`(key, _ord)` is one row).
        let on = |a: &str, b: &str| meta.key.iter().map(|k| format!("{a}.{} = {b}.{}", q(k), q(k))).collect::<Vec<_>>().join(" AND ");
        let picked = meta.columns().map(|(c, _)| format!("c.{} AS {}", q(c), q(c))).collect::<Vec<_>>().join(", ");
        return format!("WITH m AS (SELECT {key}, max({o}) AS __m FROM {rt} GROUP BY {key}), \
            c AS (SELECT r.* FROM {rt} r JOIN m ON {} AND r.{o} IS NOT DISTINCT FROM m.__m), \
            l AS (SELECT {key}, max(\"_ord\") AS __o FROM c GROUP BY {key}) \
            SELECT {out} FROM (SELECT {picked} FROM c JOIN l ON {} AND c.\"_ord\" = l.__o){deleted}{order}", on("r", "m"), on("c", "l"), o = q(o));
    }
    // Newest version per key as a grouped aggregate (a hash table), not a window (a sort).
    let cols = meta.columns().map(|(c, t)| if meta.key.iter().any(|k| k == c) { q(c) } else { newest(c, t) });
    format!("SELECT {out} FROM (SELECT {} FROM {rt} GROUP BY {key}){deleted}{order}",
            cols.collect::<Vec<_>>().join(", "))
}

/// The newest of a key's values of column `c`, of type `t`, by their rows' place in the log: what a fold of the log and a read of it take.
/// A BOOLEAN's, `_deleted` among them, goes as a TINYINT: DataFusion folds a boolean a key at a time, at ten times a number's cost.
/// (`past::keyed` folds a table's history by the same rule, as expressions: change both.)
pub fn newest(c: &str, t: &str) -> String {
    let c = crate::text::quoted(c);
    match t {
        "Boolean" => format!("CAST(first_value(CAST({c} AS TINYINT) ORDER BY \"_ord\" DESC) AS BOOLEAN) AS {c}"),
        _ => format!("first_value({c} ORDER BY \"_ord\" DESC) AS {c}"),
    }
}

/// The current rows of a keyed table, over `raw_table`. When the source already holds one row
/// per key — a single file, with nothing in the log after it — the "newest wins" window (or the
/// merge GROUP BY) is skipped, so reads of a compacted table cost a plain scan.
pub fn current_sql(meta: &TableMeta, raw_table: &str, logged: bool) -> String {
    let rt = crate::text::quoted(raw_table);
    if meta.files.len() > 1 || logged || meta.resets {
        return latest_sql(meta, raw_table, false, false);
    }
    let cols = meta.columns().map(|(c, _)| crate::text::quoted(c)).collect::<Vec<_>>().join(", ");
    format!("SELECT {cols} FROM {rt}{}", live(meta))
}

/// ` WHERE …` keeping a keyed table's live rows: not deleted, not past their TTL ("" if nothing to drop).
pub fn live(meta: &TableMeta) -> String {
    let deleted = meta.columns().any(|(c, _)| c == "_deleted").then(|| "\"_deleted\" IS NOT TRUE".to_string());
    // A view's group whose rows a change took back (its count added up to 0) is gone.
    let emptied = meta.merge.iter().find(|(_, f)| *f == "count").map(|(c, _)| format!("{} <> 0", crate::text::quoted(c)));
    let conds: Vec<String> = deleted.into_iter().chain(emptied).chain(Some(meta.ttl_sql()).filter(|t| !t.is_empty())).collect();
    if conds.is_empty() { String::new() } else { format!(" WHERE {}", conds.join(" AND ")) }
}

tokio::task_local! {
    /// Tables a request sent along with its SQL (Arrow): its queries see them by name, nothing
    /// else does, and they run on this node only (`POST /sql`, ADR-023).
    pub static SENT: Arc<Vec<(String, Vec<RecordBatch>)>>;
}

/// Does this request carry tables of its own?
pub fn sent() -> bool { SENT.try_with(|t| !t.is_empty()).unwrap_or(false) }

tokio::task_local! {
    /// The table a MERGE's queries change (`change::merge`, as its SQL name), which they read as `TARGET_NAME` with its system
    /// columns; with whether the MERGE's own text names a system column and `_deleted` (`.1`, as `mentioned::columns`), and
    /// whether it reads the table itself (`.2`). Each other table, and that one by its own name, is read as the MERGE names it:
    /// a `*` in its source is the table's columns alone, not the system columns or a keyed table's `_deleted` its queries name
    /// (L1's 12-01 report: `USING (SELECT * FROM t) AS s(a, b)` was 6 columns).
    pub static TARGET: (String, (bool, bool), bool);
}

/// The name a MERGE's queries read its target by (`TARGET`).
pub const TARGET_NAME: &str = "__pondra_target";

tokio::task_local! {
    /// The memory of the last answer a request collected (`collect`), counted until the request's body
    /// is sent: an answer sent in pieces (`answer::Settled::Pieces`) takes it over. Only the last one is kept:
    /// an earlier statement's batches were dropped when that statement ended.
    pub static HELD: std::cell::RefCell<Option<MemoryReservation>>;
}

tokio::task_local! {
    /// The pieces the one query a door sends may hand its answer to the door in (`statement::sql`): once an
    /// answer reaches `stream_bytes()`, it goes to the door as its plan makes it (`collect_or_send`).
    pub static PIECES: Arc<Pieces>;
}

/// A request's way to hand its door an answer as its plan makes it (`statement::sql`, Flight's `answered`): the door
/// gets an `answer::Answer` whose parts the statement's own future fills, as it runs on aside in all its scopes. The
/// rows come as they are made; the `End` only once the whole statement has ended (`end`): its transaction, its audit
/// line and its MAX_ROWS note are all done before a client is told its answer is whole.
pub struct Pieces {
    /// What the door takes while a query may send its answer this way (`arm`, `arm_rows`).
    armed: std::sync::Mutex<Option<Takes>>,
    /// The door's end, taken by the one answer handed over.
    hand: std::sync::Mutex<Option<tokio::sync::oneshot::Sender<crate::answer::Answer>>>,
    /// The handed answer's parts once its rows are all sent: its `End`, or its error, goes in when the statement ends.
    feed: std::sync::Mutex<Option<(Feed, Why, std::time::Duration)>>,
    /// The rows sent, once an answer was handed over: 0 at once, then the count at its end.
    sent: tokio::sync::watch::Sender<Option<u64>>,
}

/// The sending end of a handed answer's parts.
type Feed = tokio::sync::mpsc::Sender<Result<crate::answer::Part>>;

impl Pieces {
    pub fn new(hand: tokio::sync::oneshot::Sender<crate::answer::Answer>) -> Arc<Pieces> {
        Arc::new(Pieces { armed: Default::default(), hand: std::sync::Mutex::new(Some(hand)), feed: Default::default(), sent: tokio::sync::watch::channel(None).0 })
    }

    /// The statement whose answer was handed over has ended, `how` it did: its answer's `End`, or its error, so an answer
    /// whose statement failed after its rows never looks whole. Nothing when no rows were handed, or they failed already.
    /// It waits for room in the answer's two parts, so a caller whose door hasn't taken the answer yet gives it aside.
    pub async fn end(&self, how: Result<(), anyhow::Error>, notices: Vec<crate::answer::Notice>) {
        let feed = self.feed.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some((feed, why, patience)) = feed {
            let part = how.map(|()| crate::answer::Part::End(crate::answer::Status { notices, ..Default::default() }));
            if let Err(e) = give(&feed, part, patience).await {
                tell(&feed, &why, e); // (a client gone: nothing hears it; one that took nothing for `patience` hears why)
            }
        }
    }
}

/// What a door's statement gave (`told`): its own output, or the answer it handed over as its plan made it.
pub enum Told<T> {
    Done(T),
    Handed(crate::answer::Answer),
}

/// A door's statement, run where its answer may be handed over as its plan makes it: the hand-off, written once for
/// every door (HTTP, Flight, Postgres). `statement` comes boxed where it is made (a statement's future is big, and each
/// scope it went into would move it) with every scope it runs in around it, since once its answer is handed over its
/// rest runs on aside in them, on `node` (`panics::rest`), as its caller (`auth::caller`). `ended` says how that rest
/// ended, for the answer's `End`, which waits for it (`Pieces::end`). `hands`: false runs it with no hand, so its
/// answer is collected. What it said before its first row (all it said, if nothing was handed) comes back with it;
/// what it says later goes with the `End` (`answer::Status::notices`). The door's own `panics::work` covers it until
/// it returns.
pub async fn told<T, F>(node: &Arc<crate::node_state::NodeState>, statement: std::pin::Pin<Box<F>>, hands: bool, ended: fn(Result<T, String>) -> Result<()>) -> (Told<T>, Vec<crate::answer::Notice>)
where
    F: std::future::Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    let ear = crate::routines::Ear::default();
    if !hands {
        return (Told::Done(ear.scope(statement).await), ear.take());
    }
    let (hand, handed) = tokio::sync::oneshot::channel();
    let pieces = Pieces::new(hand);
    let mut handed = handed; // (after `pieces`, so dropped before it: the hand's sender, dropped with no receiver, then wakes no one; dropped after, it woke this task for nothing, a context switch a statement)
    let mut go = Box::pin(ear.scope(PIECES.scope(pieces.clone(), statement)));
    tokio::select! {
        biased;
        done = &mut go => match handed.try_recv() {
            Ok(answer) => {
                // (handed as the statement ended: its End waits aside for room in the answer's two parts, which its door
                // reads only once this returns; all it said came before its rows)
                let how = ended(Ok(done));
                node.tasks.aside(crate::auth::caller(), async move { pieces.end(how, vec![]).await });
                (Told::Handed(answer), ear.take())
            }
            Err(_) => (Told::Done(done), ear.take()),
        },
        Ok(answer) = &mut handed => {
            // Its answer goes in pieces as its plan makes them (`send_rest`): the rest of the statement (its transaction's
            // state, its audit line) is polled on the queries' runtime while its client reads, as the plan's partition tasks
            // are wherever the prefix spawned them (`spawns::off_node`). The node may still stop it for memory (`oom.rs`).
            let (said, late) = (ear.take(), ear.clone());
            let rest = crate::panics::rest(node, go); // (on this one's mark: what it wrote is in)
            node.tasks.aside(crate::auth::caller(), async move {
                let how = ended(rest.await);
                pieces.end(how, late.take()).await
            });
            (Told::Handed(answer), said)
        }
    }
}

/// What a door that arms the hand takes: a format's pieces, written on the plan's side (HTTP, the page, Flight), or the
/// rows as the plan makes them, which the door writes itself (Postgres's DataRows). `patience`: how long a part waits for
/// its door to take it before the plan stops (57014), read only when the answer goes in pieces (a setting's read costs
/// microseconds, on every query).
#[derive(Clone)]
enum Takes {
    Format(Option<String>),
    Rows { patience: fn() -> std::time::Duration },
}

/// How long a format's part waits for its door: a client that stops reading would hold the query's memory.
const FORMAT_PATIENCE: std::time::Duration = std::time::Duration::from_secs(60);

/// Lets the query a request runs send its answer in pieces, until it is dropped (`arm`).
pub struct Armed;

impl Drop for Armed {
    fn drop(&mut self) {
        let _ = PIECES.try_with(|p| *p.armed.lock().unwrap_or_else(|e| e.into_inner()) = None);
    }
}

/// Lets the query a door runs send its answer in `format`'s pieces (`collect_or_send`); nothing outside `PIECES`.
pub fn arm(format: Option<&str>) -> Armed { armed(Takes::Format(format.map(str::to_string))) }

/// Lets the query a door runs send its answer as its rows (`Part::Rows`), each part waiting up to `patience` for the door
/// to take it: a Postgres portal suspended between Executes holds its answer until its session's idle timeout.
pub fn arm_rows(patience: fn() -> std::time::Duration) -> Armed { armed(Takes::Rows { patience }) }

fn armed(takes: Takes) -> Armed {
    let _ = PIECES.try_with(|p| *p.armed.lock().unwrap_or_else(|e| e.into_inner()) = Some(takes));
    Armed
}

/// The rows of the request's answer once it was handed to its door (`Some(0)` at once, then the count at its
/// end); None before, and outside `PIECES`.
pub fn handed() -> Option<u64> { PIECES.try_with(|p| *p.sent.borrow()).ok().flatten() }

/// Waits until the request's answer is handed to its door: for ever outside `PIECES`, or if it never is.
pub async fn when_handed() {
    let Ok(mut sent) = PIECES.try_with(|p| p.sent.subscribe()) else { return std::future::pending().await };
    let reached = sent.wait_for(|s| s.is_some()).await.is_ok();
    if !reached {
        std::future::pending::<()>().await
    }
}

/// `plan` with a LIMIT of `cap` + 1 above it (`MAX_ROWS`: `App::run_query`), so the engine stops at the row that says the
/// answer is cut. A plan that isn't a query's (a statement's, a write's) is as it is.
pub fn capped(plan: datafusion::logical_expr::LogicalPlan, cap: Option<u64>) -> Result<datafusion::logical_expr::LogicalPlan> {
    use datafusion::logical_expr::LogicalPlan as P;
    match cap {
        Some(n) if !matches!(plan, P::Dml(_) | P::Ddl(_) | P::Statement(_) | P::Copy(_) | P::Explain(_) | P::Analyze(_) | P::DescribeTable(_)) => {
            Ok(datafusion::logical_expr::LogicalPlanBuilder::from(plan).limit(0, Some(usize::try_from(n).unwrap_or(usize::MAX - 1) + 1))?.build()?)
        }
        _ => Ok(plan),
    }
}

/// The size from which a query's answer goes to its door in pieces (`PONDRA_STREAM_MB`, 1 MB of Arrow: what `Results` keeps
/// at most, so an answer too big to keep goes from its plan, not held whole first), read once. 0 sends every answer in
/// pieces (the tests compare the two ways). Measured by `answer_bytes`.
pub fn stream_bytes() -> usize {
    static MB: std::sync::LazyLock<usize> = std::sync::LazyLock::new(|| crate::env::value("PONDRA_STREAM_MB"));
    *MB << 20
}

/// An answer's bytes as the query memory counts them (`collect_or_send`: each buffer once, where a page's batches share
/// their strings' buffers): the one measure of whether it goes in pieces (`statement::big`) and whether the results cache
/// keeps it (`Results::BIGGEST`), at every door (12-01 audit L9).
pub fn answer_bytes(batches: &[RecordBatch]) -> usize {
    let mut counted = datafusion::common::utils::memory::RecordBatchMemoryCounter::new();
    batches.iter().map(|b| counted.count_batch(b)).sum()
}

/// An answer's batches, collected from a plan's partitions. They are counted in the query memory
/// (DataFusion counts the operators', not what they hand back), so an answer bigger than the memory
/// stops with 53200 instead of taking the node down.
pub async fn collect(plan: Arc<dyn ExecutionPlan>, task: Arc<TaskContext>) -> Result<Vec<RecordBatch>> {
    crate::spawns::light(light(&plan), gather(plan, task, None)).await
}

/// `collect`, for the query a door sends (`App::run_query`): once `arm`ed, its answer goes to the door in pieces
/// past `stream_bytes()` (`send_rest`), and no batches come back here (`handed` says how many rows went).
pub async fn collect_or_send(plan: Arc<dyn ExecutionPlan>, task: Arc<TaskContext>) -> Result<Vec<RecordBatch>> {
    // (a plan that rests on its tables' counts may yet fail, and be run again: none of its answer goes before what may fail has ended)
    let takes = PIECES.try_with(|p| p.armed.lock().unwrap_or_else(|e| e.into_inner()).clone()).ok().flatten().filter(|_| !crate::frugal::rests() || crate::eager::settled(&plan));
    crate::spawns::light(light(&plan), gather(plan, task, takes)).await
}

/// The rows a light plan's scans read at most, in all (`light`), and their bytes (as Arrow holds them): what bounds how
/// long its partitions hold the node's threads. Over 100,000 rows of 40-character text, the CPU a statement takes (12-10,
/// 4 cores): 4-25 ms for plain functions (`lower`, `sha256`, `md5`, `SIMILAR TO`, `regexp_match`, `->>`), 40 for
/// `regexp_count`, 138 for `regexp_replace` with 'g' and groups, 185 for `levenshtein`, 292 for `to_char` of a timestamp:
/// at worst about 75 ms on each of the node's threads, where a heartbeat waits seconds before it counts as missed. A
/// function's cost goes about with its bytes, so the bytes bound the long texts that the rows don't.
pub const LIGHT_ROWS: usize = 100_000;
pub const LIGHT_BYTES: usize = 8 << 20;

/// The functions whose work their scans' counts don't bound: an answer that grows with an argument's value (`repeat('x',
/// n)`, `range(n)`, a pad's width, Spark's `sequence`, a width in Spark's format text: `format_string('%100000000s', s)`, or
/// Postgres's `format('%*s', 1048576, v)`, a width given as an argument;
/// `duck_lists::fits` holds what one builds to 1 GB, still seconds of a poll), or work that grows with the product of
/// two texts' lengths (`levenshtein`, Spark's too, `damerau_levenshtein` and the Jaro measures): a plan that calls one is
/// never light. By the names its plan holds: a function's own, never an alias (DuckDB's `printf` is `pondra_printf`, Spark's `format_string`), and
/// Spark's own where DataFusion has the name (`spark_lpad`).
const UNBOUNDED: &[&str] = &[
    "repeat", "space", "lpad", "rpad", "spark_lpad", "spark_rpad", "array_repeat", "spark_array_repeat", "array_resize", "range", "generate_series", "spark_sequence", "format_string", "pondra_printf", "format",
    "levenshtein", "damerau_levenshtein", "jaro_similarity", "jaro_winkler_similarity",
];

/// Is `plan` light: is each poll of its run short, so that its partitions may run on the node's own runtime, where they
/// start at once, rather than wake a thread of the queries' runtime (`spawns::off_node`, which keeps the node's own work
/// from waiting behind a poll of seconds: a big join's build)? Its scans' rows and bytes are known (exact: not a file's
/// bytes, which are its compressed ones) and `LIGHT_ROWS` and `LIGHT_BYTES` at most in all, and it has nothing whose work
/// they don't bound: a join, a recursive query, rows a table function makes (`range`, `generate_series`) or an unnest, a
/// window (each row's answer is its frame's, worked out again or copied for each row: `array_agg(v) OVER ()` gives each
/// of n rows all n values, `first_value(t) OVER (ORDER BY k)` one long text each, a median over a running frame selects
/// from its frame again for each row), a function of the lake's own (Python's or a Flight server's, which run apart,
/// `AsyncFuncExec`; an extension's, `OwnCode`), or one of `UNBOUNDED`. A function made in SQL is SQL in the query by now
/// (`expander`).
pub(crate) fn light(plan: &Arc<dyn ExecutionPlan>) -> bool {
    use datafusion::common::stats::Precision;
    let own = crate::registry::get().find::<OwnCode>();
    fn walk(p: &Arc<dyn ExecutionPlan>, own: Option<&OwnCode>, read: &mut (usize, usize)) -> bool {
        let name = p.name();
        let apart = p.downcast_ref::<datafusion::physical_plan::async_func::AsyncFuncExec>().is_some();
        if name.contains("Join") || matches!(name, "RecursiveQueryExec" | "WorkTableExec" | "UnnestExec" | "LazyMemoryExec" | "WindowAggExec" | "BoundedWindowAggExec") || apart || unbounded(p, own) {
            return false;
        }
        let children = p.children();
        if children.is_empty() {
            let args = datafusion::physical_plan::statistics::StatisticsArgs::new();
            return match p.statistics_from_inputs(&[], &args).map(|s| (s.num_rows, s.total_byte_size)) {
                Ok((Precision::Exact(rows), Precision::Exact(bytes))) => {
                    (read.0, read.1) = (read.0 + rows, read.1 + bytes);
                    read.0 <= LIGHT_ROWS && read.1 <= LIGHT_BYTES
                }
                _ => false, // (estimated, or not known: files, a table another engine counts, a stream, a remote part)
            };
        }
        children.into_iter().all(|c| walk(c, own, read))
    }
    walk(plan, own, &mut (0, 0))
}

/// Does `p` call a function whose work its scans' counts don't bound: one of `UNBOUNDED`, or one of the lake's own code
/// (`own`'s: in its expressions, or as one of its aggregates)? Its expressions are walked once, for both.
fn unbounded(p: &Arc<dyn ExecutionPlan>, own: Option<&OwnCode>) -> bool {
    use datafusion::common::tree_node::TreeNodeRecursion;
    let scalar = |f: &datafusion::logical_expr::ScalarUDF| UNBOUNDED.contains(&f.name()) || own.is_some_and(|own| own.scalar.iter().any(|is| is(f)));
    let mut found = false;
    let _ = p.apply_expressions(&mut |e| {
        crate::optimize::values_seen(e, &mut |e| {
            found |= e.downcast_ref::<datafusion::physical_expr::ScalarFunctionExpr>().is_some_and(|f| scalar(f.fun()));
            Ok(if found { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
        })
    });
    found || own.is_some_and(|own| own.aggregates(p))
}

/// The functions that run code of their own, whatever the rows (an extension's: the extension host's parts), as the
/// extensions that have them know them: a plan that calls one is never light (`light`).
#[derive(Default)]
pub struct OwnCode {
    scalar: Vec<fn(&datafusion::logical_expr::ScalarUDF) -> bool>,
    aggregate: Vec<fn(&datafusion::logical_expr::AggregateUDF) -> bool>,
}

impl crate::registry::Section for OwnCode {
    const NAME: &'static str = "own code";
}

impl OwnCode {
    pub fn add(&mut self, scalar: fn(&datafusion::logical_expr::ScalarUDF) -> bool, aggregate: fn(&datafusion::logical_expr::AggregateUDF) -> bool) {
        self.scalar.push(scalar);
        self.aggregate.push(aggregate);
    }

    /// Does `p` aggregate with an aggregate one? (A scalar one: `unbounded`'s walk of its expressions; over a window: a
    /// window is never light, `light`.)
    fn aggregates(&self, p: &Arc<dyn ExecutionPlan>) -> bool {
        let aggregates = p.downcast_ref::<datafusion::physical_plan::aggregates::AggregateExec>().map_or(&[][..], |a| a.aggr_expr());
        aggregates.iter().any(|f| self.aggregate.iter().any(|is| is(f.fun())))
    }
}

/// `collect`'s loop. An answer gathered whole has its rows in the order of the plan's partitions, whichever ended first, so a UNION
/// ALL's sides are as written (SQL promises no order, but a report made of them is read in it, and Postgres and DuckDB keep it):
/// nothing waits for it. `send`: the answer may go to its door in pieces, as its door takes them (`collect_or_send`).
async fn gather(plan: Arc<dyn ExecutionPlan>, task: Arc<TaskContext>, send: Option<Takes>) -> Result<Vec<RecordBatch>> {
    let pool = task.memory_pool().clone();
    let held = MemoryConsumer::new("an answer").register(&pool);
    let mut counted = RecordBatchMemoryCounter::new(); // (each buffer once: batches cut from one batch or page share theirs)
    // (its partition tasks start on the queries' runtime, with no wait for each on the node's: `spawns::starts_on_queries`)
    let schema = plan.schema();
    let mut stream = crate::spawns::starts_on_queries(|| crate::in_task::numbered(plan, task))?;
    let mut out = vec![];
    let in_order = |mut out: Vec<(usize, RecordBatch)>| {
        out.sort_by_key(|(part, _)| *part);
        out.into_iter().map(|(_, batch)| batch).collect()
    };
    while let Some((part, batch)) = stream.try_next().await? {
        // (made what its door sends (`answer::as_sent`) before it is counted when it may be handed over: the hand-off measures
        // what `big` measures, so a small answer whose strings were other rows' is not sent in pieces, nor left out of `Results`)
        let batch = match &send { Some(Takes::Format(format)) => crate::answer::as_sent(batch, format.as_deref()), _ => batch };
        if held.try_grow(counted.count_batch(&batch)).is_err() {
            return Err(too_big(&pool));
        }
        out.push((part, batch));
        if let Some(takes) = &send {
            if held.size() >= stream_bytes() && may_hand() {
                let rest = Box::pin(RecordBatchStreamAdapter::new(schema, stream.map_ok(|(_, batch)| batch)));
                return send_rest(in_order(out), rest, held, &pool, Maker::of(takes)).await;
            }
        }
    }
    keep_held(held);
    Ok(in_order(out))
}

/// The memory an answer kept for a ticket to read back holds in `pool` (Flight's `kept`): its batches counted as `gather`
/// counts them, each buffer once. None when it doesn't fit: the caller refuses it with `too_big`, and keeps nothing.
pub fn kept_memory(pool: &Arc<dyn MemoryPool>, batches: &[RecordBatch]) -> Option<MemoryReservation> {
    let held = MemoryConsumer::new("a Flight answer kept for its ticket").register(pool);
    let mut counted = RecordBatchMemoryCounter::new();
    batches.iter().try_for_each(|b| held.try_grow(counted.count_batch(b))).ok()?;
    Some(held)
}

/// The memory a statement's answer may take at most now, and its node's memory for queries: its database's room in the
/// node's line (`ledger::LakePool`), at most that line, the node's own, not the process's (11-10 audit L2: a folder's
/// databases are nodes in one process). A pool on no node's line: the process's.
fn room_of(pool: &Arc<dyn MemoryPool>) -> (usize, usize) {
    let line = crate::ledger::line_of(pool).unwrap_or_else(memory_limit);
    match pool.memory_limit() {
        datafusion::execution::memory_pool::MemoryLimit::Finite(n) => (n.min(line), line),
        _ => (line, line),
    }
}

/// The refusal of an answer bigger than the query memory (53200), with the way out. What the statement's database has of
/// it now (`room_of`) is less than the node's while the node's other databases' queries hold some (11-06 audit M10).
pub(crate) fn too_big(pool: &Arc<dyn MemoryPool>) -> anyhow::Error {
    let (room, line) = room_of(pool);
    let what = match room < line {
        true => format!("the memory this database has for queries now ({} MB of the node's {} MB: its other databases' queries hold the rest)", room >> 20, line >> 20),
        false => format!("this node's memory for queries ({} MB)", line >> 20),
    };
    crate::codes::coded("53200", format!("the answer is bigger than {what}: ask for fewer rows (a LIMIT or a filter), or write them out with COPY (…) TO a file or folder"))
}

/// The refusal of a client that went before the answer's end (57014).
fn gone() -> anyhow::Error { crate::codes::coded("57014", "the client went before the answer's end") }

/// Whether the request's door can still take an answer in pieces: its one `hand` is not given away yet.
fn may_hand() -> bool { PIECES.try_with(|p| p.hand.lock().unwrap_or_else(|e| e.into_inner()).is_some()).unwrap_or(false) }

fn take_hand() -> Option<tokio::sync::oneshot::Sender<crate::answer::Answer>> {
    PIECES.try_with(|p| p.hand.lock().unwrap_or_else(|e| e.into_inner()).take()).ok().flatten()
}

fn set_sent(rows: Option<u64>) {
    let _ = PIECES.try_with(|p| p.sent.send_replace(rows));
}

/// Why an answer's feed closed with no `End`, when its error found the channel full: the answer gives it after the parts
/// already sent (`fed`), so a client that reads to the end learns the plan's own error, not only that it was cut short.
type Why = Arc<std::sync::Mutex<Option<anyhow::Error>>>;

/// Tells the door the answer failed: as its next part, or, with the channel full, as its last (`Why`).
fn tell(tx: &Feed, why: &Why, e: anyhow::Error) {
    if let Err(tokio::sync::mpsc::error::TrySendError::Full(Err(e))) = tx.try_send(Err(e)) {
        *why.lock().unwrap_or_else(|e| e.into_inner()) = Some(e);
    }
}

/// An answer whose parts come from `rx`, two at a time, then `why` if the feed closed with no `End`. `stop`: the
/// statement's stop flag, which dropping the answer before its end sets (`audit::guarded`), so a client that goes stops
/// the plan's search still running.
fn fed(schema: SchemaRef, rx: tokio::sync::mpsc::Receiver<Result<crate::answer::Part>>, why: Why, stop: Option<Arc<std::sync::atomic::AtomicBool>>) -> crate::answer::Answer {
    let parts = futures::stream::unfold(Some((rx, why)), |state| async move {
        let (mut rx, why) = state?;
        match rx.recv().await {
            Some(part) => Some((part, Some((rx, why)))),
            None => why.lock().unwrap_or_else(|e| e.into_inner()).take().map(|e| (Err(e), None)), // (a close with no End)
        }
    });
    let parts: futures::stream::BoxStream<'static, Result<crate::answer::Part>> = match stop {
        Some(flag) => Box::pin(crate::audit::guarded(flag, parts)),
        None => Box::pin(parts),
    };
    crate::answer::Answer { schema, parts }
}

/// Sends an answer in pieces as its plan makes them: the batches so far, then the rest, each written as `format`
/// writes it (`answer::Encoding`), as `Encoded` parts of the answer the door is handed. The first piece is written before
/// the door is handed anything, so a format that can't write these columns is refused as `render` refuses it. Then the
/// door takes each part as its client reads it (two at a time), and each batch is counted only while it is written. The
/// answer's `End` waits for its statement's end (`Pieces::end`). A door that takes rows (`Maker::Rows`) gets each piece
/// as it is, and writes it itself.
async fn send_rest(out: Vec<RecordBatch>, mut stream: datafusion::physical_plan::SendableRecordBatchStream, mut held: MemoryReservation, pool: &Arc<dyn MemoryPool>, mut maker: Maker) -> Result<Vec<RecordBatch>> {
    let schema = stream.schema();
    let out = out.into_iter().map(|b| maker.lean(b)).collect();
    let mut prefix: std::collections::VecDeque<RecordBatch> = maker.pieces(out).into();
    let first = match prefix.pop_front() {
        Some(piece) => Some((maker.part(Some(&piece))?, piece.num_rows() as u64)),
        None => None,
    };
    let Some(hand) = take_hand() else { bail!("an answer in pieces has no door") };
    let (tx, rx) = tokio::sync::mpsc::channel(2);
    let why = Why::default();
    let stop = crate::audit::stop(); // (this runs inside the statement: its flag is here, and the door's answer outlives this)
    if hand.send(fed(schema, rx, why.clone(), stop)).is_err() {
        return Err(gone());
    }
    set_sent(Some(0));
    let mut rows = 0;
    let patience = maker.patience();
    let poured = async {
        if let Some((part, n)) = first {
            if let Some(part) = part {
                give(&tx, Ok(part), patience).await?;
            }
            rows = n;
        }
        pour(&mut maker, &tx, prefix, &mut stream, &mut held, pool).await
    };
    match poured.await {
        Ok(more) => {
            set_sent(Some(rows + more));
            let _ = PIECES.try_with(|p| *p.feed.lock().unwrap_or_else(|e| e.into_inner()) = Some((tx, why, patience))); // (its End when the statement ends)
            Ok(vec![])
        }
        Err(e) => {
            tell(&tx, &why, crate::codes::coded(crate::codes::of(&e), crate::codes::words(&e))); // (as it would be refused before its first rows)
            Err(e)
        }
    }
}

/// An answer already whole, sent in pieces as `send_rest` sends a plan's (`statement::answer`): its first piece is written
/// now, the rest on the queries' runtime as its client reads them, then its `End` (its statement has ended by the time its
/// door reads it). `held`'s memory goes when the last piece is written, or when the client goes (the door that holds the
/// answer counts the request for a node told to stop: `server::pieces`).
pub fn hand_out(batches: Vec<RecordBatch>, format: Option<&str>, held: Option<MemoryReservation>, node: &crate::node_state::NodeState) -> Result<crate::answer::Answer> {
    let mut maker = Maker::encoded(format);
    let schema = batches.first().map_or_else(|| Arc::new(datafusion::arrow::datatypes::Schema::empty()), |b| b.schema());
    let lean = batches.into_iter().map(|b| maker.lean(b)).collect();
    let mut parts: std::collections::VecDeque<RecordBatch> = maker.pieces(lean).into();
    let (tx, rx) = tokio::sync::mpsc::channel(2);
    let why = Why::default();
    let piece = parts.pop_front();
    if let Some(first) = maker.part(piece.as_ref())? {
        let _ = tx.try_send(Ok(first)); // (a channel of two, empty)
    }
    if piece.is_none() {
        let _ = tx.try_send(Ok(crate::answer::Part::End(Default::default()))); // (no rows: the first step was the end)
        return Ok(fed(schema, rx, why, None));
    }
    let told = why.clone();
    node.tasks.aside(crate::auth::caller(), async move {
        let _held = held;
        let written = async {
            write_all(&mut maker, &tx, parts).await?;
            step_to(&mut maker, &tx, None).await?;
            give(&tx, Ok(crate::answer::Part::End(Default::default())), FORMAT_PATIENCE).await
        };
        if let Err(e) = written.await {
            tell(&tx, &told, e);
        }
    });
    Ok(fed(schema, rx, why, None)) // (the rows are collected: no search runs after this)
}

/// Writes each piece to the door (`step_to`), and returns the rows written.
async fn write_all(maker: &mut Maker, tx: &Feed, pieces: impl IntoIterator<Item = RecordBatch>) -> Result<u64> {
    let mut rows = 0u64;
    for piece in pieces {
        rows += piece.num_rows() as u64;
        step_to(maker, tx, Some(&piece)).await?;
    }
    Ok(rows)
}

/// The pieces after the first: the prefix's, then each batch of the stream's, counted while it is written; then the
/// end. Returns the rows written.
async fn pour(maker: &mut Maker, tx: &Feed, prefix: std::collections::VecDeque<RecordBatch>, stream: &mut datafusion::physical_plan::SendableRecordBatchStream, held: &mut MemoryReservation, pool: &Arc<dyn MemoryPool>) -> Result<u64> {
    let mut rows = write_all(maker, tx, prefix).await?;
    held.free(); // (the prefix's batches are written: their memory goes)
    loop {
        let next = tokio::select! {
            next = stream.try_next() => next?,
            () = tx.closed() => return Err(gone()), // (the client went: the plan is let go now, not at its next send)
        };
        let Some(batch) = next else { break };
        // (with the batches the plan already has ready, up to a piece: a message for each of them would be one per 8,192 rows)
        let (mut ready, mut ended) = (vec![maker.lean(batch)], false);
        let mut size = crate::answer::size(&ready[0]);
        while size < crate::answer::PIECE {
            match futures::FutureExt::now_or_never(stream.try_next()) {
                Some(Ok(Some(more))) => {
                    let more = maker.lean(more);
                    size += crate::answer::size(&more);
                    ready.push(more);
                }
                Some(Ok(None)) => {
                    ended = true;
                    break;
                }
                Some(Err(e)) => return Err(e.into()),
                None => break, // (none is ready: what is goes now)
            }
        }
        held.try_grow(size).map_err(|_| too_big(pool))?;
        for piece in maker.pieces(ready) {
            rows += piece.num_rows() as u64;
            step_to(maker, tx, Some(&piece)).await?;
        }
        held.shrink(size);
        if ended {
            break;
        }
    }
    step_to(maker, tx, None).await?; // (the format's end: the answer's `End` waits for its statement's)
    Ok(rows)
}

/// Writes one step of the answer (a piece, or None: what closes its format) to the door, as its part (`Maker::part`).
async fn step_to(maker: &mut Maker, tx: &Feed, piece: Option<&RecordBatch>) -> Result<()> {
    match maker.part(piece)? {
        Some(part) => give(tx, Ok(part), maker.patience()).await,
        None => Ok(()),
    }
}

tokio::task_local! {
    /// How each batch of an Arrow answer that goes in pieces is handed to the program this node is in (`handed::piece`), for a
    /// request that asks for them so (`answer::Handed::pieces`).
    pub static HANDED_AS: fn(RecordBatch) -> Result<bytes::Bytes>;
}

/// How a handed answer's parts are made from its pieces: written in a format (`Part::Encoded`), its batches as they are for
/// the program this node is in (`HANDED_AS`, each as Arrow's stream would carry it, `answer::arrow_schema` of the first), or the
/// rows as they are (`Part::Rows`, Postgres's), and how long each waits for its door to take it (`give`).
enum Maker {
    Encoded(crate::answer::Encoding, crate::answer::FormatId),
    Handed(fn(RecordBatch) -> Result<bytes::Bytes>, crate::answer::FormatId, Option<SchemaRef>),
    Rows(std::time::Duration),
}

impl Maker {
    fn of(takes: &Takes) -> Maker {
        match takes {
            Takes::Format(format) => Maker::encoded(format.as_deref()),
            Takes::Rows { patience } => Maker::Rows(patience()),
        }
    }

    fn encoded(format: Option<&str>) -> Maker {
        let id = crate::answer::format_id(format);
        match HANDED_AS.try_with(|p| *p) {
            Ok(piece) if format == Some("arrow") => Maker::Handed(piece, id, None),
            _ => Maker::Encoded(crate::answer::Encoding::new(format), id),
        }
    }

    /// A batch as its parts carry it (`Encoding::lean`, for a format).
    fn lean(&mut self, b: RecordBatch) -> RecordBatch {
        match self {
            Maker::Encoded(enc, _) => enc.lean(b),
            Maker::Handed(..) => crate::answer::as_sent(b, Some("arrow")),
            Maker::Rows(_) => b,
        }
    }

    /// `lean`ed batches as the pieces they go in: a format's put together up to a piece (`answer::pieces`: fewer, bigger
    /// bodies to write), rows as they are. Postgres's door writes each row as its own DataRow, so one batch of them or four
    /// make the same bytes, and putting them together would only copy every byte once more.
    fn pieces(&self, batches: Vec<RecordBatch>) -> Vec<RecordBatch> {
        match self {
            Maker::Encoded(..) => crate::answer::pieces(batches),
            Maker::Handed(..) => crate::answer::pieces_to(crate::answer::PIECE / 8, batches),
            Maker::Rows(_) => batches,
        }
    }

    /// One step's part: a piece's, or (None) what ends a format's bytes; rows have no end of their own but the `End`.
    fn part(&mut self, piece: Option<&RecordBatch>) -> Result<Option<crate::answer::Part>> {
        Ok(match self {
            Maker::Encoded(enc, id) => Some(crate::answer::Part::Encoded(*id, bytes::Bytes::from(enc.step(piece)?))),
            Maker::Handed(write, id, schema) => {
                // (its end is an empty piece: an answer of one batch still goes in pieces, `Answer::settled`)
                let written = piece.map(|b| {
                    let schema = schema.get_or_insert_with(|| Arc::new(crate::answer::arrow_schema(b.schema_ref())));
                    write(crate::answer::arrow_batch(schema, b.clone())?)
                });
                Some(crate::answer::Part::Encoded(*id, written.transpose()?.unwrap_or_default()))
            }
            Maker::Rows(_) => piece.map(|b| crate::answer::Part::Rows(b.clone())),
        })
    }

    fn patience(&self) -> std::time::Duration {
        match self {
            Maker::Encoded(..) | Maker::Handed(..) => FORMAT_PATIENCE,
            Maker::Rows(patience) => *patience,
        }
    }
}

/// Gives the door one part, or says why it can't: its client went, or took no part for `patience` (a client that stops
/// reading would hold the query's memory for ever). A query whose door has two parts to read already waits here, the one
/// place it does, and rests meanwhile: another takes its turn (`app::rests`), its timeout waits where its client fetches rows
/// (`audit::rests`), and it stands in line for a turn before its plan is asked for more. What it holds then is bounded: those
/// two parts, this one, what its plan's own channels take before they are full, and the memory its plan reserved.
async fn give(tx: &Feed, piece: Result<crate::answer::Part>, patience: std::time::Duration) -> Result<()> {
    use tokio::sync::mpsc::error::TrySendError;
    let piece = match tx.try_send(piece) {
        Ok(()) => return Ok(()),
        Err(TrySendError::Closed(_)) => return Err(gone()),
        Err(TrySendError::Full(piece)) => piece,
    };
    match crate::audit::rests(tokio::time::timeout(patience, crate::app::rests(tx.send(piece)))).await {
        Ok(Ok(())) => {}
        Ok(Err(_)) => return Err(gone()),
        Err(_) if patience == FORMAT_PATIENCE => return Err(crate::codes::coded("57014", "the client took no piece of the answer for a minute")),
        Err(_) => return Err(crate::codes::coded("57014", format!("the client took no piece of the answer for {} s", patience.as_secs()))),
    }
    tokio::select! {
        on = crate::app::goes_on() => on,
        () = tx.closed() => Err(gone()), // (it leaves the line with its client)
    }
}

/// Keeps an answer's memory counted in the request's scope (`HELD`); a door with no scope of its own
/// (Postgres, Flight, MCP) releases it when the answer is returned.
fn keep_held(held: MemoryReservation) {
    let mut held = Some(held);
    let _ = HELD.try_with(|h| *h.borrow_mut() = held.take());
}

/// The memory of the answer a request kept, for the body that sends it (`statement::answer`).
pub fn take_held() -> Option<MemoryReservation> { HELD.try_with(|h| h.borrow_mut().take()).ok().flatten() }

tokio::task_local! {
    /// The stages of the one statement a request runs, while `PONDRA_TRACE_QUERY` is on (`traced`, `mark`).
    static TRACE: std::cell::RefCell<Option<StatementTrace>>;
}

/// `PONDRA_TRACE_QUERY=1`: where one HTTP `/sql` statement's time goes, one line on stderr at its end. A stage is the
/// time since the mark before it, so the stages add up to the statement's time up to its last mark.
struct StatementTrace {
    start: crate::clock::Instant,
    last: crate::clock::Instant,
    stages: Vec<(&'static str, f64)>, // (name, ms)
}

impl StatementTrace {
    fn mark(&mut self, stage: &'static str) {
        let now = crate::clock::Instant::now();
        self.stages.push((stage, (now - self.last).as_secs_f64() * 1000.0));
        self.last = now;
    }

    fn done(self) {
        let stages: Vec<String> = self.stages.iter().map(|(name, ms)| format!("{name} {ms:.3}")).collect();
        eprintln!("query {:.3}: {}", self.start.elapsed().as_secs_f64() * 1000.0, stages.join(", "));
    }
}

/// `PONDRA_TRACE_QUERY`, checked once: a statement with it off carries no trace.
fn tracing() -> bool {
    static ON: std::sync::LazyLock<bool> = std::sync::LazyLock::new(|| crate::env::is_set("PONDRA_TRACE_QUERY"));
    *ON
}

/// A request's statement, run with its trace when `PONDRA_TRACE_QUERY` is on: `mark` stages it as it goes, and
/// its line is printed when `work` ends.
pub async fn traced<T>(work: impl std::future::Future<Output = T>) -> T {
    if !tracing() {
        return work.await;
    }
    let now = crate::clock::Instant::now();
    let trace = std::cell::RefCell::new(Some(StatementTrace { start: now, last: now, stages: vec![] }));
    TRACE.scope(trace, async {
        let out = work.await;
        let _ = TRACE.try_with(|t| t.borrow_mut().take().map(StatementTrace::done));
        out
    })
    .await
}

/// Ends the stage that has run since the last mark, named `stage`. Nothing outside `traced` (or a task it spawns) is traced.
pub fn mark(stage: &'static str) {
    let _ = TRACE.try_with(|t| t.borrow_mut().as_mut().map(|t| t.mark(stage)));
}

use crate::engine::sql;

pub use crate::answer::read_ipc;

/// The schema a plan's rows have as they run: the analyzer's types, not the SQL planner's. The planner
/// types a literal such as `1e15` as a decimal with a negative scale, which no table can hold; the
/// analyzer's rules (`optimize::WholeLiterals`, type coercion) type it as the query runs. Only the
/// analyzer runs here: the optimizer keeps a plan's types (`optimize::KeepTypes` where a rule of DataFusion's doesn't, and
/// `optimize::FoldedCasts` folds what its simplifier would type otherwise), so a query that is only described (a table's
/// columns, a Flight or Postgres description) needn't be optimized to be.
pub fn run_schema(ctx: &SessionContext, plan: &datafusion::logical_expr::LogicalPlan) -> Result<datafusion::common::DFSchemaRef> {
    let state = ctx.state();
    Ok(state.analyzer().execute_and_check(plan.clone(), state.config_options(), |_, _| {})?.schema().clone())
}

/// `run_schema`, for a statement described to its caller and not run (Flight's GetFlightInfo, Postgres's Describe): each
/// scan of a table it reads in part is asked, as the optimizer leaves it (which drops none: `KeepGuarded`), what running
/// it asks (`Guarded::checked`), so a description is refused as the statement's run would be, never told the columns it
/// may not read (11-08 audit M6). A
/// statement that reads only what it may costs one optimizer pass more, and none for a caller whose scope is whole.
pub fn described(ctx: &SessionContext, plan: &datafusion::logical_expr::LogicalPlan) -> Result<datafusion::common::DFSchemaRef> {
    if !crate::rights::Scope::of_session(ctx.state_ref().read().config()).whole() { // (the session's, whose it is planned for)
        may_be_told(&ctx.state(), plan)?;
    }
    run_schema(ctx, plan)
}

/// May `plan`, planned in `state` and not run, be told to its asker: its columns (`described`), its steps (an EXPLAIN of any
/// form at any door, `engine::run_planned`)? Refused as its run would be. Nothing is asked where the scope is whole.
pub fn may_be_told(state: &SessionState, plan: &datafusion::logical_expr::LogicalPlan) -> Result<()> {
    if crate::rights::Scope::of_session(state.config()).whole() {
        return Ok(());
    }
    Ok(checked_scans(state, plan)?)
}

/// Each scan of `plan`, checked as its run would check it (`Guarded::checked`), and those of a view's own plan, which only
/// its scan reads (`Guarded::get_logical_plan`): what a view reads asks its reader too (invariant 482).
fn checked_scans(state: &SessionState, plan: &datafusion::logical_expr::LogicalPlan) -> datafusion::error::Result<()> {
    use datafusion::common::{tree_node::TreeNodeRecursion, Column};
    use datafusion::logical_expr::{expr_rewriter::unnormalize_cols, utils::conjunction, LogicalPlan, LogicalPlanBuilder};
    crate::optimize::steps_seen(&state.optimize(plan).map_err(|e| said(state, e))?, &mut |node| {
        let LogicalPlan::TableScan(scan) = node else { return Ok(TreeNodeRecursion::Continue) };
        let Ok(p) = datafusion::datasource::source_as_provider(&scan.source) else { return Ok(TreeNodeRecursion::Continue) };
        let Some(g) = p.downcast_ref::<Guarded>() else { return Ok(TreeNodeRecursion::Continue) };
        let projection = g.checked(scan.projection.as_ref(), &scan.filters)?;
        if g.inner.is::<Table>() {
            return Ok(TreeNodeRecursion::Continue); // (a table: its plan reads its files and log)
        }
        // (as `ViewTable`'s scan plans it: the columns and filters asked of it alone)
        if let Some(view) = g.inner.get_logical_plan() {
            let mut read = LogicalPlanBuilder::from(view.into_owned());
            if let Some(filter) = conjunction(unnormalize_cols(scan.filters.iter().cloned())) {
                read = read.filter(filter)?;
            }
            if let Some(columns) = projection {
                let fields: Vec<Expr> = columns.iter().map(|&i| Expr::Column(Column::from(read.schema().qualified_field(i)))).collect();
                read = read.project(fields)?;
            }
            checked_scans(state, &read.build()?)?;
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(())
}

/// A table of this lake in a session: `t` in the default schema (`public`), `s.t` in schema `s`,
/// exactly as named (SQL folds unquoted names to lower case; a name that isn't must be quoted).
pub fn table_ref(name: &str) -> datafusion::common::TableReference {
    match name.split_once('.') {
        Some((s, t)) => datafusion::common::TableReference::partial(s.to_string(), t.to_string()),
        None => datafusion::common::TableReference::bare(name.to_string()),
    }
}

/// The records of the tables and stored views a statement names (`t/…`, `q/…`), read as of one commit: what its texts
/// (the statement, and the session's temporary views it reads) refer to as tables, as DataFusion's parser resolves them
/// (`SessionState::resolve_table_references`: the names its planner asks its schemas for, CTEs left out, and each as
/// written too), then what the
/// stored views found refer to, until no new name turns up. Each round is one read of every name's `t/` and `q/` record
/// (`Catalog::get_many`), and the rounds are checked to be of one commit (`Catalog::moved_since`), all read again if not.
/// A statement's reads follow what it names, not how many tables the lake holds (the write-set rule:
/// designs/redesign/redesign.md §4). None: a text the parser doesn't take (it reads every table and view, as before).
/// `parse`: a door's query's parse, handed down as a value (`session_parsed`): the first text, the statement's own, is
/// read from it (`engine::handed_query`), every other text from its own parse (`engine::kept_query`).
pub async fn named_records(lake: &Lake, ctx: &SessionContext, texts: &[&str], parse: Option<&std::sync::OnceLock<crate::context::Parsed>>, scope: &crate::rights::Scope) -> Result<Option<Named>> {
    // (a read guard on the session's state, not a clone of it: a clone costs a statement about 0.3M instructions, and these read two settings)
    let (catalog, normalize) = {
        let shared = ctx.state_ref();
        let state = shared.read();
        let options = state.config().options();
        (options.catalog.clone(), options.sql_parser.enable_ident_normalization)
    };
    // (what a text names, `mentioned.rs`: each table as the planner asks for it, and as written, not lower-cased, so a caller
    // that names a table unquoted and then looks it up by its own name, as `views::join` does, finds it, as it did when every
    // table whose name was a word of the text was read)
    let refers = |sql: &str, parse: Option<&std::sync::OnceLock<crate::context::Parsed>>| -> Option<crate::mentioned::Mentioned> {
        let shared = ctx.state_ref();
        let state = shared.read(); // (sync, and no await while it is held)
        let stmt = match parse {
            Some(parse) => crate::engine::handed_query(&state, sql, parse), // (a door's query: its parse, handed down)
            None => crate::engine::kept_query(&state, sql), // (the statement's own parse, or a view's: `engine::kept_query`)
        };
        let stmt = stmt.map_or_else(|| crate::engine::statement_of(&state, sql), Ok).ok()?;
        crate::mentioned::Mentioned::of(sql, &stmt, normalize)
    };
    // (the tables this session's transaction made: its own entries, `txn::made_in`; and the ones it dropped: none to it)
    let (made, dropped) = crate::txn::own_tables_in(lake);
    'tries: for left in (0..3).rev() {
        let (mut named, mut asked) = (Named::default(), std::collections::BTreeSet::new());
        let mut pending: Vec<String> = texts.iter().map(|t| t.to_string()).collect();
        let (mut first, mut keys, mut own) = (None, vec![], true);
        loop {
            let mut names = vec![];
            for text in pending.drain(..) {
                let Some(m) = refers(&text, parse.filter(|_| own)) else { return Ok(None) };
                if own && m.every {
                    return Ok(Some(Named { mentioned: m, ..Named::default() })); // (a listing: every table is read, `session_reading`)
                }
                let mine = first.is_none(); // (the statement's texts, and not its views')
                if mine {
                    named.own.extend(m.tables.iter().filter_map(crate::temp::meant).map(str::to_string)); // (the session's: the lake isn't asked)
                }
                // (a temporary view's text asks for the lake's too: `CREATE TEMP VIEW t AS SELECT … FROM t` reads the table that was `t` before it)
                names.extend(local(&catalog, m.tables.iter().filter(|r| !own || crate::temp::meant(r).is_none())).filter(|n| asked.insert(n.clone())));
                match std::mem::take(&mut own) { // (the statement's own, then each text it reads)
                    true => named.mentioned = m,
                    false => named.mentioned.union(m),
                }
            }
            if names.is_empty() {
                break;
            }
            let round: Vec<String> = names.iter().flat_map(|n| [crate::store::table_key(n), format!("q/{n}")]).collect();
            let own_round = first.is_none(); // (the names the statement's own texts name, not its views')
            if own_round {
                named.direct = names.iter().cloned().collect();
            }
            let Records { found: got, at, end } = lake.cat.get_many(&round).await?;
            named.end = end;
            let since = *first.get_or_insert(at);
            if at != since && lake.cat.moved_since("", "\u{10ffff}", since, at, |k| keys.iter().any(|m: &String| m == k)) {
                continue 'tries; // (a commit between the rounds changed what an earlier one read)
            }
            for (key, raw) in round.iter().zip(got) {
                // (a table this session's transaction made is its own entry, read by `session_reading`)
                if let Some(t) = key.strip_prefix("t/").filter(|t| made.iter().any(|m| m == t)) {
                    named.tables.insert(crate::store::table_key(t), bytes::Bytes::new());
                    continue;
                }
                if key.strip_prefix("t/").is_some_and(|t| dropped.iter().any(|d| d == t)) {
                    continue;
                }
                let Some(raw) = raw else { continue };
                match key.split_once('/') {
                    Some(("t", _)) => {
                        named.tables.insert(key.clone(), raw);
                    }
                    Some((_, name)) => {
                        let v: crate::ddl::StoredView = serde_json::from_slice(&raw)?;
                        crate::history::resolved(name, &v.object_id.0); // (as its statement's history keeps it: `read_ids`)
                        if own_round {
                            named.told.extend(crate::about::deprecated(name, &v.own)); // (a view it names tagged deprecated: `session_reading`)
                        }
                        let sql = crate::about::without_hidden(&v.about, crate::routines::expand_stored(lake, &v.sql, scope).await.with_context(|| format!("view {name}"))?); // (macros as they are now, as `stored_views`)
                        pending.push(sql.clone());
                        named.views.push((name.to_string(), sql));
                    }
                    None => {}
                }
            }
            keys.extend(round);
        }
        if let (Some(since), None) = (first, named.end) {
            named.end = lake.end_of(since, |k| keys.iter().any(|m| m == k)).await?;
            if named.end.is_none() && left > 0 {
                continue 'tries;
            }
        }
        named.asked = keys;
        return Ok(Some(named));
    }
    Err(crate::codes::coded("40001", "could not serialize access: the catalog changed while the statement read its tables three times: run it again"))
}

/// What `named_records` read: each table's record by its key, and each stored view's name and expanded text; and what the
/// statement and the views it reads name (`mentioned.rs`).
#[derive(Default)]
pub struct Named {
    pub tables: std::collections::BTreeMap<String, bytes::Bytes>,
    pub views: Vec<(String, String)>,
    pub(crate) mentioned: crate::mentioned::Mentioned,
    /// The session's own tables and views that the statement's texts name (`temp::meant`), over the lake's of the name.
    pub(crate) own: std::collections::BTreeSet<String>,
    /// The tables and views of the lake that the statement's own texts name (not the ones only its views read): what it is told of when
    /// tagged deprecated (`about::deprecated`, semantic S3-7).
    pub(crate) direct: std::collections::BTreeSet<String>,
    /// What it is told of the views it names: each one tagged deprecated.
    pub(crate) told: Vec<String>,
    /// Every record looked up for them, there or not: a table's and a view's for each name.
    pub(crate) asked: Vec<String>,
    /// The log's end as of the commit the records are of: how far the statement reads their rows (`Records::end`). None: it names no
    /// table, or this node's own view moved each time they were read (the log's end as it is then).
    pub(crate) end: Option<u64>,
}

/// The names in a lake attached as `ns` of what `tables` names there (`ns.t`, a public table, and `ns.s.t`), as that lake
/// keys them, lower-cased (`mentioned.rs`; matched as the text's words were, whatever their case).
fn names_in(ns: &str, tables: &std::collections::BTreeSet<datafusion::common::TableReference>) -> std::collections::BTreeSet<String> {
    use datafusion::common::TableReference;
    tables.iter().filter_map(|r| match r {
        TableReference::Full { catalog, schema, table } if catalog.eq_ignore_ascii_case(ns) => Some(crate::text::join(schema, table)),
        TableReference::Partial { schema, table } if schema.eq_ignore_ascii_case(ns) => Some(table.to_string()),
        _ => None,
    }).map(|n| n.to_lowercase()).collect()
}

/// The names of `tables` in the session's default catalog, as the lake keys them (`schema.table`, or `table` in public).
fn local<'a>(catalog: &'a datafusion::config::CatalogOptions, tables: impl IntoIterator<Item = &'a datafusion::common::TableReference> + 'a) -> impl Iterator<Item = String> + 'a {
    tables.into_iter().filter_map(|r| {
        let r = r.clone().resolve(&catalog.default_catalog, &catalog.default_schema);
        (r.catalog.as_ref() == catalog.default_catalog.as_str()).then(|| match r.schema.as_ref() {
            crate::text::PUBLIC => r.table.to_string(),
            s => format!("{s}.{}", r.table),
        })
    })
}

/// A session with every table and stored view `sql` names registered (`named_records`: the names its parse refers
/// to, read at one commit), except `except`, which the caller registers itself, as of log segment `upto` when given
/// (every query in it reads the same rows). A lake is a catalog of schemas (`ddl.rs`): this one is the default catalog,
/// and also goes by its own name; each attached lake is a catalog by the name it was attached as, and — unless a schema
/// here has that name — its `public` tables are also that schema's (`name.table`, from before schemas).
///
/// Planned for `scope`, the statement's asker, which every caller names: the session carries it (`Scope::onto`), and what
/// is registered in it (the tables it may read, the system tables, a listing's columns) is what `scope` may see.
pub async fn session_for(lake: &Lake, sql: &str, except: &str, upto: Option<u64>, scope: &crate::rights::Scope) -> Result<SessionContext> {
    // (REPEATABLE READ's snapshot: a table whose files moved past it is read as it was then, `table_read`; a write's read
    // too, which names the snapshot as its read point: INSERT … SELECT, UPDATE, DELETE and MERGE, 12-04 audit H2)
    let held = crate::txn::repeatable().filter(|s| upto.is_none_or(|u| u == *s));
    session_reading(lake, sql, None, except, upto, held, false, scope).await
}

/// `session_for` as of commit `at`, exactly: each table as it was then. One whose files moved past `at` (a tier round, a
/// purge, a file commit since) is read through its past (`past::in_snapshot`), as a REPEATABLE READ snapshot reads it,
/// and one that can't be read so (made since, its past let go, keyed with none kept: `past::as_of`) refuses it (40001).
/// J8 piece 2's steps read a GROUP BY's joined tables so, at a run's last commit and at its own (F1).
pub async fn session_as_of(lake: &Lake, sql: &str, at: u64, scope: &crate::rights::Scope) -> Result<SessionContext> {
    session_reading(lake, sql, None, "", Some(at), Some(at), false, scope).await
}

/// `session_for` a door's query (phase 6, step 8), or a part of one spread over the nodes (`spmd::shared`): what it
/// names read from its parse in `parse`, handed down as a value (`App::query_front`, or `spmd::Slice::tree` for a
/// part), or, with none there, its text's, made once and left there for its plan (`engine::handed_query`). Nothing
/// finds its parse by its text.
pub async fn session_parsed(lake: &Lake, sql: &str, parse: &std::sync::OnceLock<crate::context::Parsed>, scope: &crate::rights::Scope) -> Result<SessionContext> {
    session_reading(lake, sql, Some(parse), "", None, crate::txn::repeatable(), false, scope).await // (REPEATABLE READ's snapshot, as `session_for`'s with no `upto`)
}

/// The tables the statements planned in a remembered run read (`session_reading`), and whether one read anything those
/// don't say: a listing, an unparsed text, a function that reads a lake, another lake, files… (sqlp1205/R1); and the
/// functions whose answers move that their plans call (`moving`).
#[derive(Default)]
pub(crate) struct Reads {
    planned: u32,
    tables: std::collections::BTreeSet<String>,
    other: bool,
    moving: std::collections::BTreeSet<String>,
}

/// What a remembered run read (`reading`): the tables its statements read, where they say them all, and the functions
/// whose answers move that their plans call (`moving`): its answer is then not kept (`App::remembered`).
pub(crate) struct Read {
    pub(crate) tables: Option<std::collections::BTreeSet<String>>,
    pub(crate) moving: std::collections::BTreeSet<String>,
}

tokio::task_local! {
    /// The recorder of the run being made (`reading`), where its statements are planned.
    pub(crate) static READS: Arc<std::sync::Mutex<Reads>>;
}

/// What `work`'s statements read (`Read`): the tables, where they say them all (None also where nothing was planned in it
/// or it read no table: a kept answer is then kept by the catalog's version, `KeptBy::At`), and what in it moves.
pub(crate) async fn reading<T>(work: impl std::future::Future<Output = T>) -> (T, Read) {
    let reads = Arc::new(std::sync::Mutex::new(Reads::default()));
    let out = READS.scope(reads.clone(), work).await;
    let r = reads.lock().unwrap();
    let tables = (r.planned > 0 && !r.other && !r.tables.is_empty()).then(|| r.tables.clone());
    (out, Read { tables, moving: r.moving.clone() })
}

/// Notes the functions whose answers move that the statement being planned calls (`engine::moving_in`: `now()`, `random()`,
/// `pg_sleep`), into the recorder of the run being made: its answer isn't kept (`App::remembered`).
pub(crate) fn moving(names: std::collections::BTreeSet<String>) { noted(|r| r.moving.extend(names)) }

/// Notes that a statement of the run being made read `table` of its lake and nothing else, with no plan that says so
/// (`sources` notes a plan's).
pub(crate) fn read_whole(table: &str) {
    noted(|r| {
        r.planned += 1;
        r.tables.insert(table.to_string());
    })
}

/// Is a run's recorder listening (`reading`)? Only then is a plan's moving search worth its walk (`engine::planned_in`).
pub(crate) fn recording() -> bool { READS.try_with(|_| ()).is_ok() }

/// Notes into the recorder of the run being made (`reading`); nothing outside one.
fn noted(f: impl FnOnce(&mut Reads)) { let _ = READS.try_with(|r| f(&mut r.lock().unwrap())); }

/// `work`, noting into the recorder `reads` when there is one (work a run started carries it: `auth::Carried`).
pub(crate) fn with_reads<T>(reads: Option<Arc<std::sync::Mutex<Reads>>>, work: impl std::future::Future<Output = T>) -> impl std::future::Future<Output = T> {
    match reads {
        Some(r) => futures::future::Either::Left(READS.scope(r, work)),
        None => futures::future::Either::Right(work), // (no `async` fn: one that awaits `work` holds it twice)
    }
}

/// `session_for`, every table and view read and their names matched against the text's words when `scan` (as every
/// statement did before `named_records`: the oracle its test checks against); `parse`, a door's query's (`session_parsed`);
/// `held`: the commit it reads each table exactly as of (`table_read`): a REPEATABLE READ snapshot's (`session_for`), or
/// `session_as_of`'s. One whose table was replaced, dropped or renamed as it was planned (40001, `stands`) is planned anew, thrice at
/// most: nothing was read of it yet. A snapshot's isn't: its transaction is told.
/// (Boxed where it is made: one copy of its body in the program, not one in each codegen unit that awaits it, step 16.)
#[allow(clippy::too_many_arguments)]
fn session_reading<'a>(lake: &'a Lake, sql: &'a str, parse: Option<&'a std::sync::OnceLock<crate::context::Parsed>>, except: &'a str, upto: Option<u64>, held: Option<u64>, scan: bool, scope: &'a crate::rights::Scope) -> futures::future::BoxFuture<'a, Result<SessionContext>> {
    let read = move || session_reading_body(lake, sql, parse, except, upto, held, scan, scope);
    let read = async move { if held.is_some() { read().await } else { again(read).await } };
    match crate::store::Draft::of_rows(read) {
        Ok(drafted) => Box::pin(drafted),
        Err(read) => Box::pin(read),
    }
}

/// `read`, planned anew, thrice at most in all, where a table of it was replaced, dropped or renamed as it was planned (40001, `stands`):
/// nothing was read of it yet.
pub(crate) async fn again<T, F: std::future::Future<Output = Result<T>>>(read: impl Fn() -> F) -> Result<T> {
    for _ in 0..2 {
        match read().await {
            Err(e) if crate::codes::of(&e) == "40001" => {}
            done => return done,
        }
    }
    read().await
}

/// `session_reading`'s body, as its box polls it.
#[allow(clippy::too_many_arguments)]
async fn session_reading_body(lake: &Lake, sql: &str, parse: Option<&std::sync::OnceLock<crate::context::Parsed>>, except: &str, upto: Option<u64>, held: Option<u64>, scan: bool, scope: &crate::rights::Scope) -> Result<SessionContext> {
    use crate::text::{mentions, split, PUBLIC};
    let reading = lake.state::<crate::readings::Readings>()?.begin(); // (from before its catalog is read: the files it lists stay while it reads, `readings.rs`)
    lake.caught_up().await?; // (a node that just started: not from an older catalog than its leader's)
    let upto = upto.or_else(crate::txn::snapshot); // (in a transaction: as of its snapshot, its writes over it)
    use datafusion::catalog::{CatalogProvider, MemoryCatalogProvider, MemorySchemaProvider};
    // (a principal under `MAX_MEMORY`: its statements' memory through its own pool over the lake's, `users::capped_session`)
    let session = crate::users::capped_session(lake, scope).unwrap_or_else(|| lake.session());
    let ctx = crate::set::apply(session).await?; // (the session's `SET datafusion.…`)
    ctx.state_ref().write().config_mut().set_extension(Arc::new(reading)); // (held by the session, and by every task planned from it)
    crate::hot::Seen::onto(&ctx, !scope.nodes_own()); // (its scans of a file read it alike, from memory or not)
    scope.onto(&ctx); // (whose it is, for everything planned in it: `Scope::of_session`)
    let asked = if scope.whole() { Arc::from("") } else { crate::script::asked() }; // (what a refusal of a column may name: `Guarded`)
    let mut temps = crate::temp::views(sql); // (the session's own, before the lake's of the same name)
    for (_, v) in temps.iter_mut() {
        let expanded = crate::routines::expand_temp_view(lake, v, scope).await?; // (read as a stored view is: the door's rewrites, with the tables' types now; the text was kept as written)
        *v = expanded;
    }
    let seen = temps.iter().fold(sql.to_string(), |t, (_, s)| format!("{t} {s}"));
    // (the tables and views it names, and theirs, read at one commit; a listing, or a statement the parser doesn't take,
    // reads every table and view as before)
    // (a MERGE's query reads its target as `TARGET_NAME`: the table's record is read with the ones its text names)
    let target = TARGET.try_with(|t| t.clone()).ok().filter(|_| crate::text::contains_ci(sql, TARGET_NAME));
    let target_text = target.as_ref().map(|(t, ..)| format!("SELECT 1 FROM {}", crate::write::sql_name(t)));
    let texts: Vec<&str> = std::iter::once(sql).chain(temps.iter().map(|(_, s)| s.as_str())).chain(target_text.as_deref()).collect();
    let records = if scan { None } else { named_records(lake, &ctx, &texts, parse, scope).await? };
    // (a listing reads every table; a text the parser doesn't take reads the tables its words name, as before)
    let listing = match &records {
        Some(n) => n.mentioned.every,
        None => ["information_schema", "show tables", "show columns"].iter().any(|w| sql.to_lowercase().contains(w)),
    };
    let (found, mentioned, (own_names, mut told, own), end) = match records {
        Some(n) if !listing => (Some((n.tables, n.views)), Some(n.mentioned), (n.direct, n.told, n.own), n.end),
        _ => (None, None, Default::default(), None),
    };
    let checks = crate::set::measure_checks(scope.limits().as_ref()); // (how it is told of an object tagged deprecated: semantic S3-7)
    // (one of the session's own that only a word of the text is, `SELECT 'v'`, a catalog's listing `WHERE relname = 'v'`: none is
    // read, so none is planned. The tables beneath it may be gone, and the statement would be refused for it)
    temps.retain(|(n, _)| found.is_none() || own.contains(n));
    let mut views = match &found {
        Some((_, views)) => views.clone(),
        None => stored_views(lake, &seen, listing, scope).await?, // (their tables are wanted too)
    };
    // (the session's own come before the lake's for the names its statement says with no schema, and the lake's are read by
    // `public.t` and by the lake's views: `temp::first`, below. A listing shows one of a name, and an unparsed text reads one)
    let apart = found.is_some() && (crate::temp::mentioned(&seen) || sent());
    if found.is_none() {
        views.retain(|(n, _)| !temps.iter().any(|(m, _)| m == n) && !crate::temp::tabled(n));
    }
    let own: Vec<String> = temps.iter().map(|(n, _)| n.clone()).collect();
    let temp_views = !own.is_empty();
    let text = views.iter().chain(&temps).fold(sql.to_string(), |t, (_, s)| format!("{t} {s}"));
    // (each function it calls, `mentioned.rs`; an unparsed text's words)
    let calls = |f: &str| match &mentioned {
        Some(m) => m.functions.contains(&f.to_lowercase()),
        None => mentions(&text, f),
    };
    // (the functions the lake's users made that it names, `engine::Tier::Mentioned`: Flight's (`POST /functions/…`), Python's
    // (`CREATE FUNCTION … LANGUAGE python`), the installed extensions' (`INSTALL … FROM`, ADR-075; a page refuses them). Every
    // one but the extensions' where it may list the session's functions or call one its text and its views' don't show: a
    // listing, SHOW FUNCTIONS, a text the parser doesn't take, anything but a query (a write's rows, a procedure, EXECUTE),
    // and a lake with others attached (their views are planned here, below))
    // (a match's spec carries its DEFINEs as text (`pondra_match`, `pondra_open`): a function only a DEFINE calls is in no parse,
    // and the matcher plans the DEFINE that reads the match with the session's functions, so it needs every one: a Python
    // one there is refused by name, 0A000, not as unknown)
    let matching = crate::views::Matchings::get();
    let matched = matching.is_some_and(|m| (m.wanted)(&text)) || calls("pondra_match") || calls("pondra_open");
    // (and Postgres's `pg_proc`, which lists them too: `pg_catalog::Functions`)
    let lists = |t: &datafusion::common::TableReference| t.schema().is_some_and(|s| s.eq_ignore_ascii_case("information_schema")) || t.table().eq_ignore_ascii_case("pg_proc");
    let every = listing || matched || !lake.attached.read().unwrap().is_empty() || mentioned.as_ref().is_none_or(|m| !m.reads || m.tables.iter().any(lists));
    let wanted = crate::engine::Calls { named: &calls, every };
    for add in crate::registry::get().section::<crate::engine::Functions>().of_mentioned() {
        add(lake, &ctx, &wanted).await?;
    }
    if matched {
        if let Some(m) = matching {
            (m.register)(&ctx); // (again, last: a DEFINE's glue sees the session's every function, the lake's own and Python ones too)
        }
    }
    // (a system column named: the tables get theirs; `_deleted` named: a keyed table's deleted rows are read too. What the
    // statement and its views name, `mentioned.rs`; a listing's or an unparsed text's, from its words)
    let (named_sys, deleted) = match &mentioned {
        Some(m) => (m.system_columns, m.deleted),
        None => crate::mentioned::columns(&text),
    };
    // (a MERGE's queries name them for its target alone: the other tables are read as its own text names them)
    let (target_deleted, (named_sys, deleted)) = (deleted, target.as_ref().map_or((named_sys, deleted), |(_, own, _)| *own));
    // (a read guard, not a clone of the state: a clone costs a statement about 0.3M instructions, and these read two settings)
    let (catalog, normalize) = {
        let shared = ctx.state_ref();
        let state = shared.read();
        let options = state.config().options();
        (options.catalog.clone(), options.sql_parser.enable_ident_normalization)
    };
    let quoted: std::collections::BTreeSet<String> = mentioned.iter().flat_map(|m| local(&catalog, &m.quoted)).collect();
    let default = ctx.catalog(&crate::ddl::lake_name(lake)).expect("the lake's catalog"); // (`lake.schema.table`)
    for s in crate::ddl::schemas(lake).await?.into_iter().filter(|s| s != PUBLIC) {
        default.register_schema(&s, Arc::new(MemorySchemaProvider::new()))?;
    }
    let named_only = found.is_some(); // (each entry is a table it names)
    // (a name it reads that is neither a table nor a view here, its text's or its views': read by a path its entries don't
    // say (a materialized view's parts, a table at a moment, a system list…), so `reading` keeps its run by the catalog's version)
    let unread: Option<Vec<String>> = match (&found, &mentioned) {
        (Some((tables, views)), Some(m)) => Some(local(&catalog, &m.tables).filter(|n| {
            let known = |n: &str| tables.contains_key(&table_key(n)) || views.iter().any(|(v, _)| v == n);
            !known(n) && !known(&n.to_lowercase())
        }).collect()),
        _ => None,
    };
    let (mut read, mut ttl) = (std::collections::BTreeSet::new(), false); // (what `reading` notes: the tables read, and one whose rows age out without a commit)
    let (made, dropped) = crate::txn::own_tables_in(lake); // (the tables this session's transaction made: its own, `txn::made_in`; and dropped)
    let (entries, end) = match found {
        Some((tables, _)) => (tables, end),
        None => {
            let (mut every, end) = lake.scan_ended("t/", "t0").await?;
            every.retain(|k, _| !dropped.iter().chain(&made).any(|d| k[2..] == **d)); // (a table it made again under the name: its own, below)
            every.extend(made.iter().map(|t| (table_key(t), bytes::Bytes::new())));
            (every, Some(end))
        }
    };
    // (one end for every table it reads, the log's as of the commit their entries are of (`Named::end`): a table read twice, two a
    // transaction wrote, or a table and a view kept over it, read one commit)
    let upto = upto.or(end).or_else(|| Some(lake.visible()));
    let mut unlisted = vec![]; // (tables a listing leaves out, which the views over them still plan against: below)
    for (key, raw) in entries {
        let name = &key[2..];
        // (a staged table is read only where the SQL names it quoted: its constraint checks, `constraints::held` and `kept`)
        let staged = crate::sys::staged_any(name) && match &mentioned {
            Some(_) => quoted.contains(name),
            None => text.contains(&crate::text::quoted(name)),
        };
        let target = target.as_ref().filter(|(t, ..)| t == name);
        if name != except && (staged || target.is_some() || !crate::sys::hidden(name) && (listing || named_only || mentions(&text, name))) {
            let (meta, stored) = match made.iter().any(|m| m == name).then(|| crate::txn::made_in(lake, name)).flatten() {
                // (a table this session's transaction made: nobody else's yet; or altered: its ALTERs over the table now; or renamed:
                // the table now, its rows under its old name until COMMIT, `txn::stored_as`)
                Some(m) => (crate::txn::read_in(lake, name, m).await?, crate::txn::stored_as(lake, name)),
                None => (lake.cat.parsed(&key, &raw)?, None), // (only the tables it names: decoding every one was half of a small query's time)
            };
            if checks != crate::users::Checks::Off && own_names.contains(name) && scope.sees(crate::rights::Object::Table(name)) {
                told.extend(crate::about::deprecated(name, &meta.about)); // (of one it may read: a tag's words are its about's)
            }
            let stored = stored.as_deref().unwrap_or(name);
            read.insert(name.to_string());
            if !listing {
                crate::history::resolved(name, &meta.object_id.0); // (as its statement's history keeps it: `read_ids`; a listing reads every table, and the names it named are looked up as its row is written, `history::ids`)
            }
            ttl |= meta.ttl.is_some();
            let touched = crate::txn::touched(name);
            if let Some((_, _, reads_itself)) = target {
                // (a MERGE's target, with its system columns, as `TARGET_NAME`; and by its own name only where the MERGE reads it)
                let target_view = if meta.kept_by().is_some() && guard_hides(scope, name, listing) {
                    empty(&ctx, &meta)?.into_view() // (hidden from this caller: not resolved for it, so no resolve error can name its metadata)
                } else {
                    table_read(lake, &ctx, stored, &meta, true, upto, held, scope).await?
                };
                let mut t = named(target_view, &meta, target_deleted)?;
                if touched {
                    t = crate::txn::overlaid(&ctx, name, &meta.sql_key(), t, true)?;
                }
                if let Some(h) = &meta.history {
                    t = crate::views::history_view(&ctx, t, h, true).await?;
                }
                if let Some(t) = guarded(scope, name, t, listing, &asked) {
                    ctx.register_table(TARGET_NAME, t)?;
                }
                if !reads_itself {
                    continue;
                }
            }
            let view = if meta.kept_by().is_some() && guard_hides(scope, name, listing) {
                empty(&ctx, &meta)?.into_view() // (hidden from this caller by `guarded`: not resolved for it, so no resolve error can name its metadata)
            } else {
                match table_read(lake, &ctx, stored, &meta, touched || named_sys, upto, held, scope).await {
                    Err(_) if listing && meta.kept_by().is_some() && !crate::text::mentions(sql, name) => continue, // (a listing shows the rest, as it does unreadable ext views)
                    v => v?,
                }
            };
            let mut t = named_whole(view, &meta, deleted)?;
            if touched {
                t = crate::txn::overlaid(&ctx, name, &meta.sql_key(), t, named_sys)?;
            }
            if let Some(h) = &meta.history {
                t = crate::views::history_view(&ctx, t, h, named_sys).await?; // (each version's __start_at and __end_at, as it is read)
            }
            match guarded(scope, name, t.clone(), listing, &asked) {
                Some(t) => {
                    ctx.register_table(table_ref(name), t)?;
                }
                None => unlisted.push((name.to_string(), beneath(name, t))),
            }
        }
    }
    let (names, direct) = (crate::ext_names::names(&text), crate::ext_names::names(sql));
    let ext_read = !names.is_empty();
    let metas = futures::future::join_all(names.iter().map(|n| crate::ext::meta(lake, n, scope))).await; // (listed at once)
    let (past, feed) = (crate::past_names::names(&text), crate::change_feed::names(&text));
    // (Iceberg v3's row lineage named: a v3 read's columns for it. `_row_id` alone names it only where no own table is read
    // beside it, nor its past, its change feed or a temporary table: there it is theirs, as it was before an Iceberg read had one;
    // `_last_updated_sequence_number` names it. Where it isn't there, the refusal says why: `read_iceberg::lineage_said`)
    let lineage = ext_read && match crate::mentioned::lineage(&text) {
        (_, true) => true,
        (row, false) => row && read.is_empty() && past.is_empty() && feed.is_empty() && !crate::temp::mentioned(&text),
    };
    for (name, meta) in names.into_iter().zip(metas) {
        let meta = match meta {
            Ok(m) => Arc::new(m.expect("files")), // (files anywhere: `ext.rs`)
            Err(_) if listing && !direct.contains(&name) => continue, // (a view's files this caller can't read, or that are gone: a listing shows the rest)
            Err(e) => return Err(e),
        };
        let meta = if lineage { crate::scan::with_lineage(meta) } else { meta };
        let view = table_view_once(lake, &ctx, &name, meta.clone(), upto, None, scope).await?;
        ctx.register_table(datafusion::common::TableReference::bare(name.clone()), named(view, &meta, false)?)?; // (another engine's names for its columns)
    }
    let past_read = !past.is_empty();
    let feed_read = !feed.is_empty();
    let written = if past_read { crate::past_names::names(&seen) } else { vec![] }; // (its asker's; the rest are stored views' it reads)
    for name in &past {
        if let Some(t) = at_read(lake, &ctx, name, upto, named_sys, scope, &asked, !written.contains(name)).await? {
            ctx.register_table(datafusion::common::TableReference::bare(name.clone()), t)?;
        }
    }
    for name in feed {
        ctx.register_table(datafusion::common::TableReference::bare(name.clone()), crate::change_feed::table(lake, &name, upto, scope).await?)?; // (`changes(t)`, M4: its feed, read as the query runs)
    }
    for name in parts_names(&text) {
        ctx.register_table(datafusion::common::TableReference::bare(name.clone()), parts_table(lake, &ctx, &name, upto, scope).await?)?; // (a materialized view's kept parts, M8c)
    }
    let attached = lake.attached.read().unwrap().clone();
    for (ns, other) in attached {
        // (what it names there, `ns.t` and `ns.s.t`, lower-cased; an unparsed text's words)
        let mut there = mentioned.as_ref().map(|m| names_in(&ns, &m.tables));
        if !listing && !there.as_ref().map_or_else(|| mentions(&text, &ns), |n| !n.is_empty()) {
            continue;
        }
        let locked = crate::users::across(lake, &other, &ns, scope).await.err().map(|e| e.to_string()); // (its own sign-in: `users::across`)
        let named_here = there.clone().filter(|_| checks != crate::users::Checks::Off && !listing && locked.is_none()); // (what it names there itself: told if tagged deprecated, as this lake's above)
        let catalog = Arc::new(MemoryCatalogProvider::new());
        for s in crate::ddl::schemas(&other).await? {
            catalog.register_schema(&s, Arc::new(MemorySchemaProvider::new()))?;
        }
        let old = default.schema(&ns).is_none();
        if old {
            default.register_schema(&ns, Arc::new(MemorySchemaProvider::new()))?;
        }
        let (entries, end) = other.scan_ended("t/", "t0").await?;
        let upto = Some(end); // (one end for its tables too, as this lake's above)
        // (its views the statement names: the tables they read are named then, below)
        let theirs = their_views(&other, &ns, &|n| there.as_ref().map_or_else(|| mentions(&text, n), |t| t.contains(&n.to_lowercase())), listing, scope, named_here.is_some().then_some(&mut told)).await?;
        let read = theirs.iter().fold(text.clone(), |t, (_, s)| format!("{t} {s}"));
        for (_, sql) in &theirs {
            match (&mut there, crate::mentioned::Mentioned::of_text(sql, normalize)) {
                (Some(t), Some(m)) => t.extend(names_in(&ns, &m.tables)),
                _ => there = None, // (a view's text the parser doesn't take: the words of them all, as before)
            }
        }
        for (key, raw) in entries {
            let name = &key[2..];
            if crate::sys::hidden(name) || !(listing || there.as_ref().map_or_else(|| mentions(&read, name), |t| t.contains(&name.to_lowercase()))) {
                continue;
            }
            let meta = other.cat.parsed(&key, &raw)?;
            if named_here.as_ref().is_some_and(|d| d.contains(&name.to_lowercase())) && scope.sees_named(&format!("{ns}.{name}")) {
                told.extend(crate::about::deprecated(name, &meta.about)); // (by its name there: on the branch a session's path is on, as it wrote it)
            }
            let qualified = format!("{ns}.{name}");
            let view = if meta.kept_by().is_some() && across_hides(scope, &qualified, listing, &locked) {
                empty(&ctx, &meta)?.into_view() // (hidden from this caller by `across`: not resolved for it, as the main read's)
            } else {
                match table_view(&other, &ctx, name, &meta, named_sys, upto, scope).await {
                    Err(_) if listing && meta.kept_by().is_some() && !crate::text::mentions(sql, name) => continue, // (a listing shows the rest)
                    v => v?,
                }
            };
            let view = named(view, &meta, deleted)?;
            let Some(view) = across(scope, &qualified, view, listing, &locked, &asked) else { continue };
            let (s, t) = split(name);
            if old && s == PUBLIC {
                default.schema(&ns).expect("registered").register_table(t.to_string(), view.clone())?;
            }
            catalog.schema(s).expect("registered").register_table(t.to_string(), view)?;
        }
        ctx.register_catalog(ns.clone(), catalog.clone());
        for (name, sql) in theirs {
            // (planned over its tables, now registered; refused as its tables are, by the grants naming it)
            let df = match self::sql(&ctx, &crate::sys::planned(&sql)?).await {
                Ok(df) => df,
                Err(_) if listing => continue, // (a listing shows what it can, as of this lake's own views)
                Err(e) => return Err(e.context(format!("{ns}.{name}"))),
            };
            let view: Arc<dyn TableProvider> = Arc::new(datafusion::catalog::view::ViewTable::new(df.into_unoptimized_plan(), Some(crate::ext_names::readable(&sql))));
            let Some(view) = across(scope, &format!("{ns}.{name}"), view, listing, &locked, &asked) else { continue };
            let (s, t) = split(&name);
            if old && s == PUBLIC {
                default.schema(&ns).expect("registered").register_table(t.to_string(), view.clone())?;
            }
            catalog.schema(s).expect("registered").register_table(t.to_string(), view)?;
        }
    }
    crate::set::tell_checks(checks, told)?; // (before it runs: ERROR refuses it)
    // (a database as it was at a moment, attached by a name of its own, `ATTACH shop AS shop_nov1 AT (…)`: what the statement
    // names there read as `shop.t AT (…)` reads it, `attach_at.rs`. Looked for only when it names something by a database's
    // or a schema's name, or lists)
    if listing || mentioned.as_ref().is_none_or(|m| m.tables.iter().any(|t| t.schema().is_some())) {
        for (ns, a) in crate::ddl::ATTACHMENTS.all(&lake.cat).await? {
            let there = mentioned.as_ref().map(|m| names_in(&ns, &m.tables));
            if a.waiting && there.as_ref().is_some_and(|n| !n.is_empty()) {
                return Err(crate::branch::attachment_waits(&ns)); // (its base's, not bound in this branch: nothing is attached to miss a table of)
            }
            let Some(m) = a.at else { continue };
            if !listing && !there.as_ref().map_or_else(|| mentions(&text, &ns), |n| !n.is_empty()) {
                continue;
            }
            let of = match crate::ddl::database(lake, &m.of).await {
                Ok(Some(of)) => of,
                _ if listing => continue,
                Ok(None) => return Err(crate::codes::coded("3D000", format!("{ns} is {} as it was at {}, and no database {} is attached now", m.of, m.said(), m.of))),
                Err(e) => return Err(e),
            };
            // (a database detached and another attached under its name: not the one the moment stood at, which is refused, not read)
            if !listing && !m.url.is_empty() && m.url != of.url {
                return Err(crate::codes::coded("22023", format!("{ns} stood at {} as it was at {}; {} is another database now: DETACH {ns}", m.of, m.said(), m.of)));
            }
            let named = |n: &str| listing || there.as_ref().map_or_else(|| mentions(&text, n), |t| t.contains(&n.to_lowercase()));
            let mut names = vec![];
            for (key, raw) in of.cat.scan_raw("t/", "t0").await? {
                // (a table made after the moment isn't there)
                if !crate::sys::hidden(&key[2..]) && named(&key[2..]) && crate::past::there(&*of.cat.parsed(&key, &raw)?, m.when) {
                    names.push(key[2..].to_string());
                }
            }
            names.extend(stored(&of).await?.keys().map(|k| k[2..].to_string()).filter(|n| named(n)));
            let catalog = Arc::new(MemoryCatalogProvider::new());
            for s in crate::ddl::schemas(&of).await? {
                catalog.register_schema(&s, Arc::new(MemorySchemaProvider::new()))?;
            }
            let old = default.schema(&ns).is_none();
            if old {
                default.register_schema(&ns, Arc::new(MemorySchemaProvider::new()))?;
            }
            let home = crate::ddl::lake_name(lake);
            let mut read_names = std::collections::BTreeSet::new();
            for name in names {
                let read = match at_read(lake, &ctx, &m.read(&home, &name)?, upto, named_sys, scope, &asked, false).await {
                    Ok(read) => read,
                    Err(_) if listing => continue,
                    Err(e) => return Err(e.context(format!("{ns}.{name}: {}.{name} as it was at {}", m.of, m.said()))),
                };
                let Some(view) = read else { continue }; // (one its reader may not see: not there, as a plain read's)
                read_names.insert(name.to_lowercase());
                let (s, t) = split(&name);
                if old && s == PUBLIC {
                    default.schema(&ns).expect("registered").register_table(t.to_string(), view.clone())?;
                }
                catalog.schema(s).expect("registered").register_table(t.to_string(), view)?;
            }
            // (a name the statement uses there that wasn't read: dropped, renamed or made again since the moment, or hidden from
            // its reader. The same words for each, so they don't tell which tables there are: `past.rs`. Not while listing)
            if let Some(gone) = there.iter().flatten().find(|n| !listing && !read_names.contains(*n)) {
                return Err(crate::codes::coded("22023", format!("{ns}.{gone}: {} has no table {gone} that was there at {}: one dropped, renamed or made again since isn't read at a moment", m.of, m.said())));
            }
            ctx.register_catalog(ns.clone(), catalog);
        }
    }
    let system_read = crate::runs::mentioned(&text) || !crate::lists::mentioned(&text).is_empty() || crate::lineage::mentioned(&text) || crate::usage::mentioned(&text) || crate::table_metrics::mentioned(&text) || crate::anomalies::mentioned(&text) || crate::health::mentioned(&text); // (a system table: its rows are the node's, not the tables' entries)
    if system_read && default.schema("pondra").is_none() {
        let text = crate::health::widened(&text); // (`pondra.health` reads the tables that hold its facts: each is there as if named)
        // (`pondra.runs`, `pondra.routines`, `pondra.tasks`, the lists; a lake's own schema called pondra is one made before 0.80, which wins as it did: 0.80 refuses a new one, 42939)
        use datafusion::catalog::SchemaProvider;
        let system = Arc::new(MemorySchemaProvider::new());
        let process = crate::node_metrics::sees_process(lake, scope).await; // (the process's samples in `pondra.metrics`: whoever runs the nodes')
        for (name, table) in crate::runs::tables(lake, scope, &text).await?.into_iter().chain(crate::users::tables(lake, scope).await?).chain(crate::objects::tables(lake, &text, scope).await?).chain(crate::ddl::depends_tables(lake, &text, scope).await?).chain(crate::copy::tables(lake, &text, scope).await?).chain(crate::each_node::tables(&text, lake, process)?) {
            system.register_table(name.into(), table)?;
        }
        let runs = match lake.cat.meta(&crate::store::table_key(crate::runs::TABLE)).await? {
            Some(meta) => named(table_view(lake, &ctx, crate::runs::TABLE, &meta, named_sys, upto, scope).await?, &meta, false)?,
            None => crate::runs::no_runs()?,
        };
        system.register_table("runs".into(), crate::runs::visible(lake, &ctx, runs, scope).await?)?;
        if crate::audit::check(&text, scope)? {
            // (a superuser's only: `audit.rs`)
            let audit = match lake.cat.meta(&crate::store::table_key(crate::audit::TABLE)).await? {
                Some(meta) => named(table_view(lake, &ctx, crate::audit::TABLE, &meta, named_sys, upto, scope).await?, &meta, false)?,
                None => crate::audit::empty()?,
            };
            system.register_table("audit".into(), audit)?;
        }
        let (lineage, usage) = (crate::lineage::mentioned(&text), crate::usage::mentioned(&text));
        if text.to_lowercase().contains("pondra.history") || text.to_lowercase().contains("pondra.learned") || lineage || usage {
            // (every statement's row: an admin's all, anyone else's their own: `history.rs`; what they learned, `learned.rs`;
            // and the edges from what they read to what they wrote, with the catalog's and the measures': `lineage.rs`)
            let kept = lake.cat.meta(&crate::store::table_key(crate::history::TABLE)).await?;
            let history = match &kept {
                Some(meta) => named(table_view(lake, &ctx, crate::history::TABLE, meta, named_sys, upto, scope).await?, meta, false)?,
                None => crate::history::empty()?,
            };
            let history = crate::history::visible(&ctx, history, scope);
            if lineage {
                // (a scope that names no one reads no statement: the catalog's and the measures' edges alone)
                system.register_table("lineage".into(), Box::pin(crate::lineage::table(lake, &ctx, history.as_ref().ok().filter(|_| kept.is_some()).cloned(), scope)).await?)?;
            }
            if usage {
                // (the same: no statement, every object 0)
                system.register_table("usage".into(), Box::pin(crate::usage::table(lake, &ctx, history.as_ref().ok().filter(|_| kept.is_some()).cloned(), scope)).await?)?;
            }
            if text.to_lowercase().contains("pondra.history") || text.to_lowercase().contains("pondra.learned") {
                let history = history?;
                if text.to_lowercase().contains("pondra.learned") {
                    system.register_table("learned".into(), crate::learned::table(&ctx, history.clone()).await?)?;
                }
                system.register_table("history".into(), history)?;
            }
        }
        let (metrics, anomalies) = (crate::table_metrics::mentioned(&text), crate::anomalies::mentioned(&text));
        let mut monitored = None; // (the monitors' rows as this query reads them: `pondra.health` reads the key facts' counts)
        if metrics || anomalies {
            let kept = match lake.cat.meta(&crate::store::table_key(crate::monitors::TABLE)).await? {
                Some(meta) => Some(named(table_view(lake, &ctx, crate::monitors::TABLE, &meta, named_sys, upto, scope).await?, &meta, false)?),
                None => None,
            };
            if metrics {
                // (each table's versions as its files tell them, and the older ones the monitors' sweep kept)
                system.register_table("table_metrics".into(), Box::pin(crate::table_metrics::table(lake, kept.clone(), scope)).await?)?;
            }
            if anomalies {
                // (what looks unusual in them now: `seasonal.rs`)
                system.register_table("anomalies".into(), Box::pin(crate::anomalies::table(lake, kept.clone(), scope)).await?)?;
            }
            monitored = kept;
        }
        if crate::find::names(&text, "pondra", "expectations") {
            // (its name until 12-02: the checks of tables too, later, so `pondra.checks`, M19)
            return Err(crate::codes::coded("42P01", "pondra.expectations is pondra.checks now: a row per check, with its object, rule, condition, on_violation and failed_rows"));
        }
        if text.to_lowercase().contains("pondra.flows") || text.to_lowercase().contains("pondra.checks") {
            // (a materialized view's flow and its checks: `views::system`)
            let counts = match lake.cat.meta(&crate::store::table_key(crate::views::EXPECTED)).await? {
                Some(meta) => ctx.read_table(table_view(lake, &ctx, crate::views::EXPECTED, &meta, false, upto, scope).await?)?.collect().await?,
                None => vec![],
            };
            for (name, table) in crate::views::system(lake, counts, upto, scope).await? {
                system.register_table(name.into(), table)?;
            }
        }
        if text.to_lowercase().contains("pondra.rejects") {
            system.register_table("rejects".into(), crate::rejects::shown(lake, &ctx, upto, scope).await?)?; // (the rows views' expectations dropped, of the objects the caller may read: `rejects.rs`)
        }
        if crate::vars::mentioned(&text) {
            system.register_table("variables".into(), crate::vars::table()?)?; // (the session's or the run's: `vars.rs`)
        }
        default.register_schema("pondra", system.clone())?;
        if crate::health::mentioned(&text) {
            // (a view over the tables just registered: planned once they are there)
            system.register_table("health".into(), Box::pin(crate::health::table(lake, &ctx, monitored, scope)).await?)?;
        }
    }
    // (a sequence read as Postgres's is, where nothing else has the name: a session's own table or view comes first, so its rights
    // to a sequence behind one aren't asked. A statement of tables and views looks for none)
    for name in unread.iter().flatten() {
        let at = table_ref(name);
        if crate::temp::meant(&at).is_some() || views.iter().any(|(v, _)| v == name) || ctx.table_exist(at.clone()).unwrap_or(false) {
            continue; // (an error: no such schema, which its planning says)
        }
        if let Some(row) = crate::seq::row(lake, name, scope).await? {
            ctx.register_table(at, row)?;
        }
    }
    let strict = !listing && except.is_empty();
    if apart {
        register_views(&ctx, std::mem::take(&mut views), &[], std::mem::take(&mut unlisted), strict, listing).await?; // (over the lake's tables, whatever the session has)
        crate::temp::first(&ctx, &default)?;
    }
    if let Ok(sent) = SENT.try_with(|t| t.clone()) {
        for (name, batches) in sent.iter() {
            let schema = batches.first().map(|b| b.schema()).unwrap_or_else(|| Arc::new(Schema::empty()));
            ctx.deregister_table(name.as_str())?; // (named for this request: it wins)
            ctx.register_table(name.as_str(), Arc::new(MemTable::try_new(schema, vec![batches.clone()])?))?;
        }
    }
    crate::temp::register(&ctx, |n| mentions(&seen, n), named_sys, deleted)?; // (the session's temporary tables, read as the lake's are)
    if let Some((t, ..)) = &target {
        crate::temp::register_as(&ctx, t, TARGET_NAME)?; // (a MERGE into one: its target)
    }
    // (a listing shows what it can; and so does a session without `except`, whose caller registers that table after, as a
    // view's new rows: a view over it, only named in the query (a subquery's alias, `views::written_in`), can't be planned
    // yet, and the query fails by itself if it reads one)
    views.extend(temps);
    register_views(&ctx, views, &own, unlisted, strict, listing).await?;
    if listing {
        let direct = crate::ext_names::names(sql);
        for n in crate::ext_names::names(&text).into_iter().filter(|n| !direct.contains(n)) {
            ctx.deregister_table(datafusion::common::TableReference::bare(n))?; // (files its views read: theirs, not tables to list)
        }
    }
    // (what a remembered run notes (`reading`): the tables its entries read, and whether it read anything they don't say:
    // a listing, an unparsed text, a view or a file's name, a function the engine doesn't have, a table that ages out, the
    // system tables, another lake, a request's tables)
    let other = !named_only || unread.as_ref().is_none_or(|n| !n.is_empty()) || temp_views || ext_read || past_read || feed_read || ttl || every || system_read
        || !lake.attached.read().unwrap().is_empty()
        || SENT.try_with(|s| !s.is_empty()).unwrap_or(false)
        || mentioned.as_ref().is_none_or(|m| m.functions.iter().any(|f| !crate::engine::own_functions().contains(f)));
    noted(|r| {
        r.planned += 1;
        r.tables.extend(read);
        r.other |= other;
    });
    if (listing || shows_columns(sql) || crate::asks::showing()) && !scope.whole() {
        shown(&ctx, &[own, past].concat()).await?; // (a table granted in part, as DESCRIBE or a listing shows it: the columns its user may read)
    }
    Ok(ctx)
}

/// Does a statement show tables' columns (DESCRIBE, SHOW COLUMNS), reading none of their rows?
fn shows_columns(sql: &str) -> bool {
    match crate::text::head(sql).as_str() {
        "describe" | "desc" => true,
        "show" => crate::text::contains_ci(sql, "columns"),
        _ => false,
    }
}

/// `ctx`'s tables as a statement that shows their columns (DESCRIBE, SHOW COLUMNS, `information_schema`) shows them to a
/// user granted some of them: one granted in part, or one it holds another privilege on, with the columns it may read
/// (`Guarded::shown`), and so with no name of one it may not. The views over it were planned against all of its columns
/// first (`register_views`), so a view granted whole reads what it reads. The session's own views and the statement's queries
/// read at a moment (`(SELECT …) AT (…)`), `own`, were granted by nobody: each shows the columns that a query of it may read
/// (`v AS SELECT * FROM t` told every column of `t`).
async fn shown(ctx: &SessionContext, own: &[String]) -> Result<()> {
    use datafusion::catalog::view::ViewTable;
    for name in own {
        let Ok(view) = ctx.table_provider(table_ref(name)).await else { continue }; // (one that couldn't be planned, in a listing)
        let Some(plan) = view.downcast_ref::<ViewTable>().map(|v| v.logical_plan().clone()) else { continue };
        if described(ctx, &plan).is_ok() {
            continue;
        }
        let read = |c: &datafusion::common::Column| {
            let one = datafusion::logical_expr::LogicalPlanBuilder::from(plan.clone()).project([Expr::Column(c.clone())]).and_then(|b| b.build());
            one.is_ok_and(|one| described(ctx, &one).is_ok())
        };
        let columns = plan.schema().columns().into_iter().filter(read).map(|c| c.name).collect();
        ctx.deregister_table(table_ref(name))?;
        ctx.register_table(table_ref(name), Arc::new(Guarded { inner: view, name: name.clone(), columns: Some(Some(columns)), why: None, shown: false, asked: Arc::from(""), rows: None }))?;
    }
    for c in ctx.catalog_names() {
        let Some(catalog) = ctx.catalog(&c) else { continue };
        for s in catalog.schema_names() {
            let Some(schema) = catalog.schema(&s) else { continue };
            for t in schema.table_names() {
                let Some(p) = schema.table(&t).await? else { continue };
                let Some(g) = p.downcast_ref::<Guarded>().filter(|g| !matches!(g.columns, Some(None))) else { continue };
                let shown = Arc::new(Guarded { shown: true, ..g.clone() });
                schema.deregister_table(&t)?;
                schema.register_table(t, shown)?;
            }
        }
    }
    Ok(())
}

/// A memory pool for one statement, over the lake's (which every statement shares): what its operators reserve goes
/// through it (`task_with_peak`), so `PeakRecordingPool`'s peak is the most that statement held at once.
pub fn peak_pool(ctx: &SessionContext) -> Arc<PeakRecordingPool> {
    Arc::new(PeakRecordingPool::new(ctx.runtime_env().memory_pool.clone()))
}

/// The task a statement's plan runs on: `state`'s own (`SessionState::task_ctx`), but with `peak` for its memory pool,
/// and without the session's tables of functions where `plan` doesn't read them. The caches, the object stores and the
/// spill disk are the lake's, and the session isn't made again. A plan's calls were bound as it was planned, so it runs
/// without the tables; only DataFusion's `information_schema.routines` and `parameters` read them as they run (a
/// streaming table's, `StreamingTableExec`), so a plan with a streaming table keeps them. (Copying them, four maps of
/// every function the session has, was 42k instructions a statement: step 8's optimize stage.) A spread plan's stages
/// keep them (`spmd::stage_ctx`).
pub fn task_with_peak(state: &SessionState, peak: &Arc<PeakRecordingPool>, plan: &Arc<dyn ExecutionPlan>) -> Result<Arc<TaskContext>> {
    use datafusion::physical_plan::streaming::StreamingTableExec;
    let rt = RuntimeEnvBuilder::from_runtime_env(state.runtime_env()).with_memory_pool(peak.clone()).build_arc()?;
    if crate::optimize::any_exec(plan, &mut |p| p.is::<StreamingTableExec>()) {
        return Ok(Arc::new(TaskContext::from(state).with_runtime(rt)));
    }
    use std::collections::HashMap;
    Ok(Arc::new(TaskContext::new(None, state.session_id().to_string(), state.config().clone(), HashMap::new(), HashMap::new(), HashMap::new(), HashMap::new(), rt)))
}

/// A job's run's pool (`peaked`), over the lake's (`lake`), and the lake's session states over it by their partitions:
/// each made once a run (`job_state`), where a statement's own would make its state again (7% of a short query).
struct JobPeak {
    lake: Pool,
    peak: Arc<PeakRecordingPool>,
    states: std::sync::Mutex<std::collections::HashMap<usize, SessionState>>,
}

tokio::task_local! {
    /// The job's run being made (`peaked`).
    static JOB_PEAK: Arc<JobPeak>;
}

/// `run`, every session made in it over `lake`'s pool (`lake.rt`) taking one pool over it (`job_state`, `engine::sessions`),
/// with the most its statements held at once: a job's run's peak (its `pondra.runs` row's `peak_memory`, J9). A run in a
/// run is the outer one's too: its pool is over the outer's.
pub(crate) async fn peaked<T>(lake: &Pool, run: impl std::future::Future<Output = T>) -> (T, usize) {
    let outer = JOB_PEAK.try_with(|j| same_pool(&j.lake, lake).then(|| j.peak.clone() as Pool)).ok().flatten();
    let peak = Arc::new(PeakRecordingPool::new(outer.unwrap_or_else(|| lake.clone())));
    let job = Arc::new(JobPeak { lake: lake.clone(), peak: peak.clone(), states: Default::default() });
    let out = JOB_PEAK.scope(job, run).await;
    (out, peak.peak_reserved())
}

/// `kept`, a lake's session state of `partitions`, over the pool of the job's run being made over that lake's (`peaked`):
/// `over` makes it from that pool, once a run (a state the lake makes again meanwhile, after a CREATE FUNCTION, is the next
/// run's). None outside a run, or for another lake.
pub(crate) fn job_state(kept: &SessionState, partitions: usize, over: impl FnOnce(Pool) -> SessionState) -> Option<SessionState> {
    let job = JOB_PEAK.try_with(|j| j.clone()).ok().filter(|j| same_pool(&j.lake, &kept.runtime_env().memory_pool))?;
    let mut states = job.states.lock().unwrap();
    Some(states.entry(partitions).or_insert_with(|| over(job.peak.clone())).clone())
}

fn same_pool(a: &Pool, b: &Pool) -> bool { std::ptr::addr_eq(Arc::as_ptr(a), Arc::as_ptr(b)) }

/// Whether a query ran out of memory, so a frugal run may help (DataFusion's "Resources exhausted", 53200).
/// A spill past its cap carries the same words (53100), and a frugal run would spill to the cap again.
pub fn exhausted(e: &anyhow::Error) -> bool { format!("{e:#}").contains("Resources exhausted") && crate::codes::of(e) != "53100" }

/// A session made to run frugally: hash joins as sort-merge joins (hash joins can't spill), sorts
/// keeping 1 MB aside to merge, and the rewrites in `frugal.rs` (a window over whole partitions as a GROUP BY).
/// Over one partition, where DataFusion plans every join as a hash join, `frugal::SpillingJoins` makes them sort-merge joins.
pub fn frugal(ctx: &SessionContext) {
    let state = ctx.state_ref();
    let mut state = state.write();
    let o = state.config_mut().options_mut();
    (o.optimizer.prefer_hash_join, o.execution.sort_spill_reservation_bytes) = (false, 1 << 20);
    crate::frugal::mark(o);
}

/// Whether what runs is a second try (`frugally`'s), for a caller that must know what the first may have left.
pub fn retrying() -> bool { crate::frugal::tried() == Some(false) }

/// Run `work` on `ctx` within memory (`within_memory`), and once more, with no plan resting on its tables' counts, where one that did
/// was refused for a number past its type (`undecided::safe_early`), or for memory or a spill's room, which its first groupings or an
/// answer held whole (`collect_or_send`) may have taken. An answer half sent is never run again: its client has the first rows. The paths that run a query for someone go through it: a door's query (`app::App::run_query`),
/// `CREATE TABLE … AS` and `INSERT … SELECT` (`write::write_files`) and a node's share of one (`spmd::insert_share`),
/// and `COPY … TO` a file or a Delta or Iceberg table (`copy::copy_to`). Not a Kafka topic (records sent are sent),
/// and not the shares of a spread query or COPY: when one fails, the coordinator runs it again from its own node.
pub async fn frugally<T, F: std::future::Future<Output = Result<T>>>(node: &crate::node_state::NodeState, ctx: &SessionContext, work: impl Fn(SessionContext) -> F) -> Result<T> {
    let rests = &std::sync::atomic::AtomicBool::new(false);
    let noted = |ctx| {
        let work = &work;
        async move {
            let r = work(ctx).await;
            rests.store(crate::frugal::rests(), std::sync::atomic::Ordering::Relaxed);
            r
        }
    };
    match within_memory(node, ctx, true, &noted).await {
        Err(e) if rests.load(std::sync::atomic::Ordering::Relaxed) && matches!(crate::codes::of(&e), "22003" | "53200" | "53100") && handed().is_none() => within_memory(node, ctx, false, &work).await,
        r => r,
    }
}

/// `df` run, for a writer that takes its plan's parts side by side in one task: a stream for each, in its part's order, worked out in
/// a task of its own, on the queries' runtime, as a SELECT's parts are. Polled where they are taken, all of them were worked out on
/// one core. A stream let go ends its task, and one no part of which is asked for is a few batches ahead, no more. On a page, or on
/// a runtime of one thread, they are polled where they are taken.
pub async fn plan_parts(df: DataFrame) -> Result<Vec<datafusion::execution::SendableRecordBatchStream>> {
    let parts = df.execute_stream_partitioned().await?;
    Ok(match parts.len() {
        0 | 1 => parts,
        _ => crate::spawns::starts_on_queries(|| parts.into_iter().map(|part| datafusion::physical_plan::common::spawn_buffered(part, 2)).collect()),
    })
}

/// Run `work` on `ctx`, and once more when it ran out of memory: on a frugal copy of `ctx` (`frugal`), which
/// shares its catalogs, so the retry reads the tables the first try registered at the same snapshot, and changes
/// only its own options (`ctx` itself is never changed). Out of memory is the pool refusing (`exhausted`), or the
/// node's memory watch stopping the first try (`panics::first_try`: what grows without asking the pool, as a
/// median's copies of its values do). `first`: whether this is a first try (`frugal::trying`).
async fn within_memory<T, F: std::future::Future<Output = Result<T>>>(node: &crate::node_state::NodeState, ctx: &SessionContext, first: bool, work: &impl Fn(SessionContext) -> F) -> Result<T> {
    let (mut one_part, mut stopped) = (false, false);
    match crate::panics::first_try(crate::frugal::trying(first, async { work(ctx.clone()).await }), |r| matches!(r, Err(e) if exhausted(e) && handed().is_none())).await {
        Ok(Err(e)) if exhausted(&e) && handed().is_none() => one_part = merging_a_sort(&e),
        Ok(r) => return r,
        Err(crate::panics::Stopped::Again) if handed().is_none() => stopped = true, // (the watch stopped the first try, and its memory has gone)
        Err(_) => {
            // (stopped on its first try and not run again: its memory stayed over the line, or half its answer was sent)
            crate::metrics::add(&node.metrics.stopped_for_memory, 1); // (on its node: a request's, or a view's rerun outside any, 11-09 audit L9)
            anyhow::bail!(crate::oom::OOM)
        }
    }
    let mut state = ctx.state(); // (it copies the options: `frugal` changes only the copy's)
    if stopped {
        // (the pool never refused the first try, so the retry holds half its room: else it grows as far, and is stopped again)
        let pool = crate::ledger::Capped::halved(state.runtime_env().memory_pool.clone());
        let rt = RuntimeEnvBuilder::from_runtime_env(state.runtime_env()).with_memory_pool(pool).build_arc()?;
        state = datafusion::execution::SessionStateBuilder::new_from_existing(state).with_runtime_env(rt).build();
    }
    let copy = SessionContext::new_with_state(state);
    frugal(&copy);
    if one_part {
        copy.state_ref().write().config_mut().options_mut().execution.target_partitions = 1;
    }
    retried(node, stopped, crate::frugal::trying(false, async { work(copy).await }).await)
}

/// A frugal retry's answer (`frugally`). When the watch stopped the first try (`stopped`) and the retry, holding half the
/// pool, ran out of it, the answer is the watch's stop, counted, as when the watch stops the retry itself: which of the two
/// ended the retry turned on a few milliseconds, and the answer and `pondra_queries_stopped_for_memory_total` turned with
/// it (harness `scale`'s memory line, red on CI 12-01: the pool's "Failed to allocate …" and a count of 0).
fn retried<T>(node: &crate::node_state::NodeState, stopped: bool, r: Result<T>) -> Result<T> {
    match r {
        Err(e) if stopped && exhausted(&e) => {
            crate::metrics::add(&node.metrics.stopped_for_memory, 1);
            Err(anyhow::anyhow!(crate::oom::OOM))
        }
        r => r,
    }
}

/// Whether the pool refused a sort's merge: a partition's merge of its spilled runs, or the merge of the partitions'
/// sorted streams into one. A sort spills, but those merges hold a batch of every stream they read, and with four
/// partitions each holding its share the last one was refused: under a 2 GB cap a sort of 60 M rows by a string to a
/// file failed so with or without compressed spill, and on one partition it answered (100.6 s, 3.6 GB spilled; DuckDB
/// 78 s, 10.9 GB). So such a query runs again on one partition: it has the pool to itself, and no merge across.
fn merging_a_sort(e: &anyhow::Error) -> bool {
    let words = format!("{e:#}");
    words.contains("SortPreservingMergeExec") || words.contains("ExternalSorterMerge")
}

/// A table (`t AT (…)`: ADR-043), a view or a query (`v AT (…)`, `(SELECT …) AT (…)`: V4) as it was, by its name
/// `"at:…"`, guarded as a plain read of it is: an attached lake's by the grants naming it; None when its reader may not
/// see it at all. `inside`: one a stored view, or a view or a query read at a moment, reads, which is there for it however its
/// reader is granted, and refused when read (`beneath`). A query's is guarded table by table (`view_at`).
#[allow(clippy::too_many_arguments)]
fn at_read<'a>(lake: &'a Lake, ctx: &'a SessionContext, name: &'a str, upto: Option<u64>, sys: bool, scope: &'a crate::rights::Scope, asked: &'a Arc<str>, inside: bool) -> futures::future::BoxFuture<'a, Result<Option<Arc<dyn TableProvider>>>> {
    Box::pin(async move {
        let (table, t, attached) = match crate::past::view(lake, name, scope, inside).await? {
            Some(v) if v.query => return Ok(Some(view_at(lake, ctx, &v, upto, sys, scope, asked).await?)),
            Some(v) => (v.name.clone(), view_at(lake, ctx, &v, upto, sys, scope, asked).await?, false),
            None => crate::past::table(lake, ctx, name, upto, sys, scope, inside).await?,
        };
        let seen = if attached { across(scope, &table, t.clone(), false, &None, asked) } else { guarded(scope, &table, t.clone(), false, asked) };
        Ok(match (seen, inside) {
            (Some(t), _) => Some(t),
            (None, true) => Some(beneath(&table, t)),
            (None, false) => None,
        })
    })
}

/// A view or a query read at a moment (`past::view`): its query planned over the tables in it as they were, each
/// registered for that as `at_read` reads it, and taken out after. Each is read before any is registered, so one read
/// at a moment of its own in it, which registers its own for itself, takes out none of these.
async fn view_at(lake: &Lake, ctx: &SessionContext, v: &crate::past::ViewAt, upto: Option<u64>, sys: bool, scope: &crate::rights::Scope, asked: &Arc<str>) -> Result<Arc<dyn TableProvider>> {
    use datafusion::common::TableReference;
    let mut read = vec![];
    for name in &v.inside {
        read.push(at_read(lake, ctx, name, upto, sys, scope, asked, true).await?.expect("one read inside is there"));
    }
    for (name, t) in v.inside.iter().zip(read) {
        ctx.register_table(TableReference::bare(name.clone()), t)?;
    }
    let planned = self::sql(ctx, &crate::sys::planned(&v.sql)?).await;
    for name in &v.inside {
        ctx.deregister_table(TableReference::bare(name.clone()))?;
    }
    let df = anyhow::Context::with_context(planned, || format!("{} AT (…)", v.name))?;
    Ok(Arc::new(datafusion::catalog::view::ViewTable::new(df.into_unoptimized_plan(), Some(crate::ext_names::readable(&v.sql)))))
}

/// The stored views' records as the catalog last read them, with its version (`stored`): one lake, one entry.
pub(crate) struct StoredViews(crate::lake_state::ByVersion<Arc<std::collections::BTreeMap<String, bytes::Bytes>>>);

impl crate::lake_state::LakeState for StoredViews {
    const NAME: &'static str = "stored_views_read";
    const ABOUT: &'static str = "the stored views' records, as the catalog last read them";
    fn make() -> Self { StoredViews(Default::default()) }
}

/// The stored views' records (`q/`) of `lake`, read again only after a commit: every statement asks, and most name no view.
pub(crate) async fn stored(lake: &Lake) -> Result<Arc<std::collections::BTreeMap<String, bytes::Bytes>>> {
    let kept = lake.state::<StoredViews>()?;
    kept.0.get(lake.cat.version(), || async { Ok(Arc::new(lake.cat.scan_raw("q/", "q0").await?)) }).await
}

/// The stored views (`CREATE VIEW`) `sql` names, and the ones they name; every one for a listing.
/// (Boxed where it is made, step 16: one copy of its body in the program, not one in each codegen unit that awaits it.)
pub fn stored_views<'a>(lake: &'a Lake, sql: &'a str, listing: bool, scope: &'a crate::rights::Scope) -> futures::future::BoxFuture<'a, Result<Vec<(String, String)>>> {
    Box::pin(stored_views_body(lake, sql, listing, scope))
}

/// `stored_views`' body, as its box polls it.
async fn stored_views_body(lake: &Lake, sql: &str, listing: bool, scope: &crate::rights::Scope) -> Result<Vec<(String, String)>> {
    let (mut text, mut views) = (sql.to_string(), vec![]);
    let stored = stored(lake).await?; // (decoded and expanded only when named: every query paid for every view)
    loop {
        let more: Vec<(&String, &bytes::Bytes)> = stored.iter()
            .filter(|(k, _)| !views.iter().any(|(m, _): &(String, String)| m == &k[2..]) && (listing || crate::text::reads(&text, &k[2..]))).collect();
        if more.is_empty() {
            return Ok(views);
        }
        for (k, raw) in more {
            let v: crate::ddl::StoredView = serde_json::from_slice(raw)?;
            // (macros as they are now; the path it was made under is in its text. One that can't be read is told by its name, and left
            // out of a listing as one that can't be planned is: `register_views`)
            let read = match crate::routines::expand_stored(lake, &v.sql, scope).await {
                Err(_) if listing => v.sql,
                read => read.with_context(|| format!("view {}", &k[2..]))?,
            };
            let sql = crate::about::without_hidden(&v.about, read);
            text.push_str(&format!(" {sql}"));
            views.push((k[2..].to_string(), sql));
        }
    }
}

/// The stored views of `other`, attached as `ns`, that a statement names (`named`, by their names in `other`; every one, for
/// a listing), each as the query it reads there: its macros expanded as its own lake's views are (`stored_views`), its tables
/// named in `ns` and the views of `other` it reads inlined (`redirect.rs`). So `ns.sales.v` reads as `sales.v` does in `other`.
/// `told`: where each one tagged deprecated is told (`about::deprecated`, semantic S3-7), when the statement's checks are on.
async fn their_views(other: &Lake, ns: &str, named: &(dyn Fn(&str) -> bool + Sync), listing: bool, scope: &crate::rights::Scope, mut told: Option<&mut Vec<String>>) -> Result<Vec<(String, String)>> {
    let host = crate::host::Asking::of(other, scope);
    let mut out = vec![];
    for (key, raw) in stored(other).await?.iter() {
        let name = &key[2..];
        if !(listing || named(name)) {
            continue;
        }
        let v: crate::ddl::StoredView = serde_json::from_slice(&raw)?;
        if let Some(told) = told.as_mut().filter(|_| scope.sees_named(&format!("{ns}.{name}"))) {
            told.extend(crate::about::deprecated(name, &v.own)); // (one the statement names, tagged deprecated: `session_reading`)
        }
        let read = match crate::routines::expand_stored(other, &v.sql, scope).await {
            Err(_) if listing => continue, // (as `stored_views`)
            read => read.with_context(|| format!("view {ns}.{name}"))?,
        };
        let sql = crate::about::without_hidden(&v.about, read); // (its private measures left out: `about::hidden`)
        out.push((name.to_string(), crate::redirect::redirect(&host, sql, ns.to_string(), 0).await?));
    }
    Ok(out)
}

/// Stored views over the tables `ctx` has now — again, if they are there already: a node's shares
/// of its tables replace them (`spmd.rs`), and the views must read those. One view may use
/// another: until none is left. A view its user may not see (`guarded`) is there for the views over it to be planned
/// against, and taken out after, as a table is (`unlisted`, `session`'s). `own`: those that are the session's temporary ones,
/// which no grant names, so none is asked for: what each reads is guarded as it is anywhere (a user granted some tables was
/// told their own view isn't there). Their user wrote them, so each is planned as a statement of its user's is, with none of
/// what they may not see there: `v AS SELECT * FROM t` would tell them that `t` is, and its columns.
pub async fn register_views(ctx: &SessionContext, mut views: Vec<(String, String)>, own: &[String], unlisted: Vec<(String, Arc<dyn TableProvider>)>, strict: bool, listing: bool) -> Result<()> {
    if views.is_empty() {
        return Ok(()); // (most statements name no view: the state's copy below and its drop were 0.23M instructions of each)
    }
    let scope = &crate::rights::Scope::of_session(ctx.state_ref().read().config()); // (the session's: none, nothing)
    let mut failed = None;
    let asked: Arc<str> = Arc::from(""); // (a view granted in part: its refusals name no column)
    // (what is there for the lake's views alone; not where the session has a table of the name already)
    let mut planned_only: Vec<(datafusion::common::TableReference, Arc<dyn TableProvider>)> = vec![];
    for (name, t) in unlisted {
        if !ctx.table_exist(table_ref(&name))? {
            ctx.register_table(table_ref(&name), t.clone())?;
            planned_only.push((table_ref(&name), t));
        }
    }
    // (one copy of the session's state for every view: its catalog is the session's, so each view registered is seen by
    // those planned after it. `sql` made two copies of all of it for each view: 40% of registering 100 views)
    let mut state = ctx.state();
    crate::untyped::listen(&mut state, views.iter().map(|(_, sql)| sql.as_str()))?;
    while !views.is_empty() {
        let before = views.len();
        let mut left = vec![];
        for (name, sql) in views {
            let own = own.contains(&name);
            for (at, _) in planned_only.iter().filter(|_| own) {
                ctx.deregister_table(at.clone())?;
            }
            let planned = crate::engine::view_plan(&state, &crate::sys::planned(&sql)?).await;
            for (at, t) in planned_only.iter().filter(|_| own) {
                ctx.register_table(at.clone(), t.clone())?;
            }
            match planned {
                Ok(plan) => {
                    ctx.deregister_table(table_ref(&name))?;
                    planned_only.retain(|(at, _)| *at != table_ref(&name)); // (the session's own view, over what it hides)
                    let view = Arc::new(datafusion::catalog::view::ViewTable::new(plan, Some(crate::ext_names::readable(&sql)))); // (its files as SQL named them)
                    let read = if own { Some(view.clone() as Arc<dyn TableProvider>) } else { guarded(scope, &name, view.clone(), listing, &asked) };
                    let read = read.unwrap_or_else(|| {
                        let unseen = beneath(&name, view);
                        planned_only.push((table_ref(&name), unseen.clone()));
                        unseen
                    });
                    ctx.register_table(table_ref(&name), read)?;
                }
                Err(e) => {
                    failed = Some(anyhow::anyhow!("view {name}: {e}"));
                    left.push((name, sql));
                }
            }
        }
        if left.len() == before {
            match failed {
                Some(e) if strict => return Err(e),
                _ => break,
            }
        }
        views = left;
    }
    for (at, _) in planned_only {
        ctx.deregister_table(at)?;
    }
    Ok(())
}

/// Run `sql` with table `source` standing for just `rows` (new rows of a streaming source); every
/// other table it mentions is read from the lake as usual.
pub async fn over(lake: &Lake, source: &str, rows: Vec<RecordBatch>, sql: &str) -> Result<RecordBatch> {
    let meta: TableMeta = lake.cat.get::<TableMeta>(&table_key(source)).await?.ok_or_else(|| anyhow::anyhow!("no table {source}"))?;
    let sql = crate::sys::planned(sql)?;
    // (rows under SQL's names, in SQL's order: a `*` lists them as it did when the task or view was planned, after a column
    // moved too; what read them before a move reads them by name since, `ddl::keep_readers`)
    let (out, batches) = crate::fresh::run(lake, source, meta.sql_schema()?, &rows, &sql, "", Ok).await?; // (its plan kept, when it reads the rows alone)
    Ok(datafusion::arrow::compute::concat_batches(&out, &batches)?)
}

/// A session for `sql` where table `source` is just `rows`, as columns `s`.
pub async fn over_ctx(lake: &Lake, source: &str, s: SchemaRef, rows: Vec<RecordBatch>, sql: &str, scope: &crate::rights::Scope) -> Result<SessionContext> {
    let ctx = session_for(lake, sql, source, None, scope).await?;
    let rows = rows.iter().map(|b| conform(b, &s)).collect::<Result<Vec<_>>>()?;
    ctx.register_table(table_ref(source), Arc::new(MemTable::try_new(s, vec![rows])?))?;
    Ok(ctx)
}

/// The first table in the FROM clause (looking inside a FROM subquery): the stream a view follows,
/// or the table a distributed query slices.
pub fn first_table(sql: &str) -> Result<String> { Ok(first_read(sql)?.0) }

/// `first_table`, and what the query reads it through, at any depth, whose rows aren't that table's as they come: a set
/// operation (its left side's table, else its right's, beside the other side's rows), a recursive CTE (its first term's,
/// else any it joins in its rounds), or rows that no table keeps, first in a FROM (`generate_series(1, 7) d LEFT JOIN t`: the
/// first table beside them, or in a subquery). A view of such a query runs whole (`views::reads_apart`).
pub fn first_read(sql: &str) -> Result<(String, Option<Through>)> {
    use datafusion::sql::sqlparser::ast::*;
    /// The recursive CTEs in scope, innermost last, each with whether it is being read (its own name in it is no table),
    /// and what was read through so far.
    #[derive(Default)]
    struct First<'a> {
        ctes: Vec<(&'a Cte, bool)>,
        through: Option<Through>,
    }
    impl<'a> First<'a> {
        fn query(&mut self, q: &'a Query) -> Option<String> {
            let outer = self.ctes.len();
            self.ctes.extend(q.with.iter().filter(|w| w.recursive).flat_map(|w| &w.cte_tables).map(|c| (c, false))); // (a view's others are written in: `views::writing_in`)
            let found = self.body(&q.body);
            self.ctes.truncate(outer);
            found
        }
        /// (read through something, or beside rows of no table, the view runs whole: any table it reads says when)
        fn body(&mut self, b: &'a SetExpr) -> Option<String> {
            match b {
                SetExpr::Select(s) => self.from(&s.from),
                SetExpr::SetOperation { left, right, .. } => {
                    self.through.get_or_insert(Through::Set);
                    self.body(left).or_else(|| self.body(right))
                }
                SetExpr::Query(q) => self.query(q),
                _ => None,
            }
        }
        fn from(&mut self, tables: &'a [TableWithJoins]) -> Option<String> {
            let mut factors = tables.iter().flat_map(|t| std::iter::once(&t.relation).chain(t.joins.iter().map(|j| &j.relation)));
            if let first @ Some(_) = self.factor(factors.next()?) {
                return first;
            }
            let beside = factors.find_map(|f| self.factor(f))?;
            if self.through != Some(Through::Recursion) {
                self.through = Some(Through::Made);
            }
            Some(beside)
        }
        fn factor(&mut self, f: &'a TableFactor) -> Option<String> {
            match f {
                TableFactor::Table { args: Some(_), .. } => None, // (a function's rows)
                TableFactor::NestedJoin { table_with_joins, .. } => self.from(std::slice::from_ref(table_with_joins)),
                TableFactor::Table { name, .. } => {
                    let n = crate::text::object(name);
                    let Some(i) = self.ctes.iter().rposition(|(c, _)| crate::text::ident(&c.alias.name) == n) else { return Some(n) };
                    if std::mem::replace(&mut self.ctes[i].1, true) {
                        return None;
                    }
                    self.through = Some(Through::Recursion);
                    let cte = self.ctes[i].0;
                    self.query(&cte.query)
                }
                TableFactor::Derived { subquery, .. } => self.query(subquery),
                _ => None,
            }
        }
    }
    match &crate::parsed::once(sql)?[..] {
        [Statement::Query(q)] => {
            let mut first = First::default();
            // (a query with no table at all: nothing for its changes to come from, so it is refused whole)
            let table = first.query(q).or_else(|| {
                first.through = Some(Through::Made); // (its FROM has none: `SELECT d, (SELECT count(*) FROM t …) FROM range(7) d`)
                let made = made_in(sql).0;
                crate::spmd::tables(sql)?.into_iter().find(|t| !made.contains(t))
            });
            let table = table.ok_or_else(|| crate::codes::coded("0A000", "a materialized view follows a table: its query reads none (CREATE TABLE … AS keeps an answer once)"))?;
            Ok((table, first.through))
        }
        _ => bail!("a view is one SELECT … FROM <table> …"),
    }
}

/// The functions whose rows `sql` reads in a FROM, and those it calls to say which (`generate_series(current_date - 6, current_date)`):
/// a plan has their answers alone.
pub(crate) fn made_in(sql: &str) -> (Vec<String>, Vec<String>) {
    use datafusion::sql::sqlparser::ast::*;
    #[derive(Default)]
    struct Made(Vec<String>, Vec<String>);
    impl Visitor for Made {
        type Break = ();
        fn pre_visit_table_factor(&mut self, f: &TableFactor) -> std::ops::ControlFlow<()> {
            let mut calls = |e: &Expr| {
                if let Expr::Function(f) = e {
                    self.1.push(crate::text::object(&f.name));
                }
                std::ops::ControlFlow::<()>::Continue(())
            };
            let _ = match f {
                TableFactor::Table { args: Some(args), .. } => crate::walk::visit_expressions(args, &mut calls),
                TableFactor::Function { args, .. } => crate::walk::visit_expressions(args, &mut calls),
                _ => return std::ops::ControlFlow::Continue(()),
            };
            if let TableFactor::Table { name, .. } | TableFactor::Function { name, .. } = f {
                self.0.push(crate::text::object(name));
            }
            std::ops::ControlFlow::Continue(())
        }
    }
    let mut made = Made::default();
    if let Ok(stmts) = crate::parsed::once(sql) {
        let _ = stmts.iter().try_for_each(|s| crate::walk::visit(s, &mut made));
    }
    (made.0, made.1)
}

/// What a query reads its first table through (`first_read`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Through {
    Set,
    Recursion,
    Made,
}

/// The rows a file commit gave or took, as the log's readers (feeds, CDC, Kafka) read them: worked out by a query of the
/// commit's files, so the engine's, not the catalog's that keeps the lake.
/// Rows of `table` a file commit gives the log's readers (`Segment::files`): its files' rows as
/// they were then, with their system columns (stored names), from the `from`-th on and `rows`
/// of them at most; `removed`: the rows of the files it took out.
pub async fn filed_rows(lake: &Lake, seg: &Segment, table: &str, removed: bool, from: u64, rows: u64) -> Result<Vec<RecordBatch>> {
    let (Some(filed), Some(meta)) = (seg.files.get(table), lake.cat.meta(&table_key(table)).await?) else { return Ok(vec![]) };
    let meta = crate::sys::with_sys(&meta);
    let schema = meta.schema()?;
    let (ctx, end, mut at, mut out) = (lake.session(), from.saturating_add(rows), 0u64, vec![]);
    for f in if removed { &filed.removed } else { &filed.added } {
        let (lo, hi) = (at.max(from), (at + f.rows).min(end));
        if lo < hi {
            out.extend(crate::lake_scan::file_rows(lake, &ctx, f, &meta, &schema, crate::lake_scan::Pick::Range(lo - at, hi - at)).await?.collect().await?);
        }
        at += f.rows;
        if at >= end {
            break;
        }
    }
    out.iter().map(|b| conform(b, &schema)).collect()
}

/// Rows of `table` a file commit deleted by position (`Filed::deleted`), with their system
/// columns (stored names): each file's rows at the places its new deletes name.
pub async fn deleted_rows(lake: &Lake, seg: &Segment, table: &str) -> Result<Vec<RecordBatch>> {
    let (Some(filed), Some(meta)) = (seg.files.get(table), lake.cat.meta(&table_key(table)).await?) else { return Ok(vec![]) };
    let meta = crate::sys::with_sys(&meta);
    let schema = meta.schema()?;
    let mut out = vec![];
    for (f, deletes) in &filed.deleted {
        out.extend(crate::adopt::rows_deleted(lake, &meta, f, deletes, &schema).await?);
    }
    out.iter().map(|b| conform(b, &schema)).collect()
}

#[cfg(test)]
mod tests {

    /// The views' parts a query reads, by name as its identifiers read them: a quote inside one is printed doubled.
    #[test]
    fn parts_names_read_a_quote_inside_a_name() {
        let sql = r#"SELECT * FROM "parts:a""b" AS x JOIN "parts:s.v" ON true JOIN "parts:a""b" ON true, "c""d""#;
        assert_eq!(super::parts_names(sql), ["parts:a\"b", "parts:s.v"]);
    }

    /// A kept tail's rows of segments (`after`, `u`] (`Tail::between`, what a weighing spans, J8 P9): `after` inside the tail
    /// skips the rows of the segments up to it, a segment with no rows of the table counts none, and past the tail's last
    /// segment nothing more comes.
    #[test]
    fn a_tails_rows_between_two_segments_are_theirs_alone() {
        use datafusion::arrow::array::{AsArray, Int64Array};
        use datafusion::arrow::datatypes::{DataType, Field, Int64Type, Schema};
        use datafusion::arrow::record_batch::RecordBatch;
        use std::sync::Arc;
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
        let batch = |v: Vec<i64>| RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(v))]).unwrap();
        let mut t = super::Tail { of: (3, Default::default()), through: 9, ..Default::default() };
        // (segments 4, 6 and 9 with rows of it, 7 with none; 6's in two batches)
        t.add(vec![(4, vec![batch(vec![1, 2])]), (6, vec![batch(vec![3]), batch(vec![4, 5])]), (7, vec![]), (9, vec![batch(vec![6])])], &schema).unwrap();
        let values = |bs: Vec<RecordBatch>| bs.iter().flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec()).collect::<Vec<i64>>();
        assert_eq!(values(t.between(3, 9)), [1, 2, 3, 4, 5, 6], "the whole tail");
        assert_eq!(values(t.between(4, 9)), [3, 4, 5, 6], "after 4");
        assert_eq!(values(t.between(5, 6)), [3, 4, 5], "6 alone: 5 has none");
        assert_eq!(values(t.between(6, 7)), Vec::<i64>::new(), "7 has none");
        assert_eq!(values(t.between(7, 20)), [6], "past its last segment, nothing more");
        assert_eq!(values(t.between(9, 20)), Vec::<i64>::new());
    }

    /// The sides of a UNION ALL come as they are written, though each is a task of its own and any may end first, and so do they under a
    /// filter and a projection: gathered on many threads, on one, and as a page plans them.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_union_all_s_sides_come_as_they_are_written() -> anyhow::Result<()> {
        use datafusion::arrow::{array::AsArray, datatypes::Int64Type};
        use datafusion::prelude::SessionConfig;
        let sides = (1..=9).map(|i| format!("SELECT {i}::BIGINT AS x")).collect::<Vec<_>>().join(" UNION ALL ");
        let session = || crate::engine::session(SessionConfig::new().with_target_partitions(4), Default::default());
        for (ctx, page) in [(session(), false), (crate::in_task::planned(session()), true)] {
            for sql in [sides.clone(), format!("SELECT x + 0 AS x FROM ({sides}) q WHERE x > 0"), format!("SELECT count(*) AS x FROM range(1) UNION ALL SELECT * FROM ({sides}) q WHERE x > 1")] {
                for _ in 0..30 {
                    let plan = crate::engine::sql(&ctx, &sql).await?.create_physical_plan().await?;
                    let rows = super::collect(plan, ctx.task_ctx()).await?;
                    let rows: Vec<i64> = rows.iter().flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec()).collect();
                    assert_eq!(rows, (1..=9).collect::<Vec<i64>>(), "{sql}, on a page: {page}");
                }
            }
        }
        Ok(())
    }

    /// A light plan's partitions run on the runtime its query runs on, where they start at once, and so do the tasks they
    /// spawn; a plan that may hold a thread long (a join, scans over `LIGHT_ROWS` rows or `LIGHT_BYTES`) has its partitions
    /// on the queries' runtime (`spawns::off_node`), as has every task outside a run. Heavy whatever its rows: a recursive query, rows a
    /// table function makes, an unnest, a window, a function that runs apart (Python's, a Flight server's), one of `UNBOUNDED`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn a_light_plans_partitions_run_where_its_query_runs() -> anyhow::Result<()> {
        use datafusion::arrow::array::{Array, ArrayRef, AsArray, Int64Array, StringArray};
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::arrow::record_batch::RecordBatch;
        use datafusion::logical_expr::async_udf::{AsyncScalarUDF, AsyncScalarUDFImpl};
        use datafusion::logical_expr::{create_udf, ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};
        use datafusion::prelude::{SessionConfig, SessionContext};
        use std::sync::Arc;
        crate::oom::trace();
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let rows = |from: usize, n: usize| RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from_iter_values(from as i64..(from + n) as i64)) as ArrayRef]);
        let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(4).with_batch_size(16));
        // (t: 4 partitions of 4 batches of 16 rows; big: 4 partitions whose rows are one more than the line in all)
        let t = (0..4).map(|p| (0..4).map(|b| rows(p * 64 + b * 16, 16)).collect::<Result<Vec<_>, _>>()).collect::<Result<Vec<_>, _>>()?;
        let quarter = super::LIGHT_ROWS / 4 + 1;
        let big = (0..4).map(|p| rows(p * quarter, quarter).map(|b| vec![b])).collect::<Result<Vec<_>, _>>()?;
        ctx.register_table("t", Arc::new(datafusion::datasource::MemTable::try_new(schema.clone(), t)?))?;
        ctx.register_table("big", Arc::new(datafusion::datasource::MemTable::try_new(schema.clone(), big)?))?;
        // (wide: 16 rows, 4 a partition, of text a ninth of the byte line each: light by its rows, not by its bytes)
        let texts = Arc::new(Schema::new(vec![Field::new("v", DataType::Utf8, false)]));
        let long = "x".repeat(super::LIGHT_BYTES / 9);
        let wide = (0..4).map(|_| RecordBatch::try_new(texts.clone(), vec![Arc::new(StringArray::from(vec![long.as_str(); 4])) as ArrayRef]).map(|b| vec![b])).collect::<Result<Vec<_>, _>>()?;
        ctx.register_table("wide", Arc::new(datafusion::datasource::MemTable::try_new(texts.clone(), wide)?))?;
        // (where a value is worked out: its thread)
        ctx.register_udf(create_udf("at", vec![DataType::Int64], DataType::Utf8, Volatility::Volatile, Arc::new(|args: &[ColumnarValue]| {
            let n = match &args[0] { ColumnarValue::Array(a) => a.len(), ColumnarValue::Scalar(_) => 1 };
            Ok(ColumnarValue::Array(Arc::new(StringArray::from(vec![std::thread::current().name().unwrap_or("?").to_string(); n]))))
        })));
        // (a function that runs apart, as Python's and a Flight server's do)
        #[derive(Debug, PartialEq, Eq, Hash)]
        struct Apart(Signature);
        impl ScalarUDFImpl for Apart {
            fn name(&self) -> &str { "apart" }
            fn signature(&self) -> &Signature { &self.0 }
            fn return_type(&self, _: &[DataType]) -> datafusion::common::Result<DataType> { Ok(DataType::Int64) }
            fn invoke_with_args(&self, _: ScalarFunctionArgs) -> datafusion::common::Result<ColumnarValue> { datafusion::common::exec_err!("apart runs apart") }
        }
        #[async_trait::async_trait]
        impl AsyncScalarUDFImpl for Apart {
            async fn invoke_async_with_args(&self, args: ScalarFunctionArgs) -> datafusion::common::Result<ColumnarValue> { Ok(args.args[0].clone()) }
        }
        ctx.register_udf(AsyncScalarUDF::new(Arc::new(Apart(Signature::exact(vec![DataType::Int64], Volatility::Volatile)))).into_scalar_udf());
        let plan = |sql: &str| {
            let (ctx, sql) = (ctx.clone(), sql.to_string());
            async move { anyhow::Ok(ctx.sql(&sql).await?.create_physical_plan().await?) }
        };
        for (sql, light) in [
            ("SELECT max(at(v)) FROM t WHERE v % 2 = 0", true),
            ("SELECT max(at(a.v)) FROM t a JOIN t b ON a.v = b.v + 1", false),
            ("SELECT max(at(v)) FROM big WHERE v % 2 = 0", false),
            ("SELECT max(at(CAST(length(v) AS BIGINT))) FROM wide", false),
        ] {
            let p = plan(sql).await?;
            assert_eq!(super::light(&p), light, "{sql}");
            let rows = super::collect(p, ctx.task_ctx()).await?;
            let at = rows[0].column(0).as_string::<i32>().value(0).to_string();
            assert_eq!(at == "pondra-query", !light, "{sql}: its partitions ran on {at}");
        }
        for sql in [
            "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT n FROM r",
            "SELECT value FROM range(10)",
            "SELECT unnest([v, v]) FROM t",
            "SELECT apart(v) FROM t",
            "SELECT length(repeat('x', v)) FROM t",
            "SELECT cardinality(range(v)) FROM t",
            "SELECT levenshtein(CAST(v AS TEXT), 'x') FROM t",
            "SELECT max(v) OVER (ORDER BY v) FROM t",
            // (a whole partition's one value goes to each of its rows: over 100k rows, 10^10 values in one poll)
            "SELECT cardinality(array_agg(v) OVER ()) FROM t",
        ] {
            assert!(!super::light(&plan(sql).await?), "{sql}");
        }
        #[cfg(feature = "spark")] // (a width in Spark's format text grows the answer: `printf` is format_string's other name)
        {
            ctx.register_udf(datafusion_spark::function::string::format_string().as_ref().clone());
            for sql in ["SELECT length(format_string('%5s', v)) FROM t", "SELECT length(printf('%5s', v)) FROM t"] {
                assert!(!super::light(&plan(sql).await?), "{sql}");
            }
        }
        // (Postgres's `format`, a width given as an argument: a stand-in by its name, which is what the plan holds; the
        // engine's own is `pg_functions`', above this floor)
        ctx.register_udf(create_udf("format", vec![DataType::Utf8, DataType::Int64, DataType::Utf8], DataType::Utf8, Volatility::Immutable, Arc::new(|args: &[ColumnarValue]| Ok(args[2].clone()))));
        assert!(!super::light(&plan("SELECT length(format('%*s', v, 'x')) FROM t").await?));
        Ok(())
    }

    /// `OwnCode`: an aggregate of its own is found where the plan aggregates with it.
    #[tokio::test]
    async fn own_code_is_found_in_aggregates() -> anyhow::Result<()> {
        use datafusion::arrow::array::{ArrayRef, Int64Array};
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::arrow::record_batch::RecordBatch;
        use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
        use std::sync::Arc;
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from_iter_values(0..64)) as ArrayRef])?;
        let ctx = datafusion::prelude::SessionContext::new();
        ctx.register_table("t", Arc::new(datafusion::datasource::MemTable::try_new(schema, vec![vec![batch]])?))?;
        // (sum stands for an extension's aggregate)
        let own = super::OwnCode { scalar: vec![], aggregate: vec![|f| f.name() == "sum"] };
        for (sql, called) in [
            ("SELECT sum(v) FROM t", true),
            ("SELECT v % 2, sum(v) FROM t GROUP BY v % 2", true),
            ("SELECT max(v) FROM t", false),
        ] {
            let plan = ctx.sql(sql).await?.create_physical_plan().await?;
            let mut found = false;
            plan.apply(|p| {
                found |= super::unbounded(p, Some(&own));
                Ok(if found { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
            })?;
            assert_eq!(found, called, "{sql}");
        }
        Ok(())
    }

    /// `UNBOUNDED` holds the names plans hold: each is the own name of one of the engine's functions, never an alias,
    /// which a plan never shows.
    #[cfg(feature = "spark")] // (`format_string`, `spark_*`)
    #[test]
    fn the_unbounded_are_functions_own_names() {
        let state = crate::engine::session(datafusion::prelude::SessionConfig::new(), std::sync::Arc::new(datafusion::execution::runtime_env::RuntimeEnv::default())).state();
        for name in super::UNBOUNDED {
            assert!(state.scalar_functions().get(*name).is_some_and(|f| f.name() == *name), "{name}");
        }
    }

    /// `sql`'s answer as a door is handed it (`Pieces`, `arm`, `collect_or_send`): its statement, running, and the answer.
    async fn handed(text: &str) -> anyhow::Result<(std::sync::Arc<super::Pieces>, tokio::task::JoinHandle<anyhow::Result<usize>>, crate::answer::Answer)> {
        use super::*; // (its `sql` would hide a parameter of that name)
        let ctx = datafusion::prelude::SessionContext::new();
        let plan = ctx.sql(text).await?.create_physical_plan().await?;
        let (task, (hand, answer)) = (ctx.task_ctx(), tokio::sync::oneshot::channel());
        let pieces = Pieces::new(hand);
        let statement = PIECES.scope(pieces.clone(), async move {
            let _armed = arm(Some("ndjson"));
            collect_or_send(plan, task).await.map(|kept| kept.len())
        });
        let running = tokio::spawn(statement);
        Ok((pieces, running, answer.await?))
    }

    /// An answer handed to its door in pieces gives its rows as its plan makes them, and its `End` only once its statement
    /// has ended (`Pieces::end`): one whose statement fails after its rows is an error at its door, never whole, and one its
    /// door drops stops its plan (57014).
    #[tokio::test]
    async fn a_handed_answer_is_whole_only_once_its_statement_ends() -> anyhow::Result<()> {
        use futures::StreamExt;
        let sql = "SELECT v FROM generate_series(1, 3000000) AS g(v)"; // (24 MB of Arrow: past `stream_bytes`)
        let lines = |b: &[u8]| b.iter().filter(|c| **c == b'\n').count();
        for ends_well in [true, false] {
            let (pieces, running, answer) = handed(sql).await?;
            let read = tokio::spawn(futures::TryStreamExt::try_fold(answer.encoded(), 0, move |n, piece| async move { anyhow::Ok(n + lines(&piece)) }));
            assert_eq!(running.await??, 0, "its rows went to the door, none kept");
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            assert!(!read.is_finished(), "rows all sent, the statement's end not yet: the door waits for its End");
            pieces.end(if ends_well { Ok(()) } else { Err(anyhow::anyhow!("failed after its rows")) }, vec![]).await;
            match (ends_well, read.await?) {
                (true, Ok(n)) => assert_eq!(n, 3_000_000),
                (false, Err(e)) => assert!(e.to_string().contains("failed after its rows"), "{e:#}"),
                (_, other) => panic!("ends well {ends_well}: {other:?}"),
            }
        }
        let (_, running, mut answer) = handed(sql).await?;
        assert!(matches!(answer.parts.next().await, Some(Ok(crate::answer::Part::Encoded(..)))));
        drop(answer);
        let stopped = running.await?.expect_err("a dropped answer stops its plan");
        assert_eq!(crate::codes::of(&stopped), "57014", "{stopped:#}");
        Ok(())
    }

    /// A door that takes rows (`arm_rows`, Postgres's) gets each batch as the plan makes it, then, once the statement ends,
    /// what it said after its rows in its End's status (`Answer::batches_then`).
    #[tokio::test]
    async fn a_door_that_takes_rows_hears_what_its_statement_said_after_them() -> anyhow::Result<()> {
        use super::*;
        let ctx = datafusion::prelude::SessionContext::new();
        let plan = ctx.sql("SELECT v FROM generate_series(1, 3000000) AS g(v)").await?.create_physical_plan().await?;
        let (task, (hand, answer)) = (ctx.task_ctx(), tokio::sync::oneshot::channel());
        let pieces = Pieces::new(hand);
        let running = tokio::spawn(PIECES.scope(pieces.clone(), async move {
            let _armed = arm_rows(|| std::time::Duration::from_secs(60));
            collect_or_send(plan, task).await.map(|kept| kept.len())
        }));
        let ended = crate::answer::Ended::default();
        let rows = futures::TryStreamExt::try_fold(answer.await?.batches_then(ended.clone()), 0, |n, b| async move { anyhow::Ok(n + b.num_rows()) });
        let read = tokio::spawn(rows);
        assert_eq!(running.await??, 0, "its rows went to the door, none kept");
        let late = crate::answer::Notice::notice("said after its rows");
        pieces.end(Ok(()), vec![late.clone()]).await;
        assert_eq!(read.await??, 3_000_000);
        assert_eq!(ended.lock().unwrap().take().map(|s| s.notices), Some(vec![late]));
        Ok(())
    }

    /// A heavy plan's run starts with the queries' runtime entered (`spawns::starts_on_queries`): its partition tasks are that
    /// runtime's from the start, with no wait for each left on the node's runtime, whose end woke a parked thread of it
    /// (#1140's hop: q20 at SF1 14% slower). They run off the node's runtime as before, so its own work never waits behind
    /// them; a run that goes stops them, and a partition's panic is its query's. A light plan's stay where its query runs.
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn a_heavy_plans_partitions_start_on_the_queries_runtime() -> anyhow::Result<()> {
        use datafusion::arrow::array::{Array, ArrayRef, AsArray, Int64Array, StringArray};
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::arrow::record_batch::RecordBatch;
        use datafusion::logical_expr::{create_udf, ColumnarValue, Volatility};
        use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
        use std::sync::Arc;
        use std::time::{Duration, Instant};
        crate::oom::trace();
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        // (4 partitions of `batches` batches of `rows` rows: 4 x 1,000 x 30 is past `LIGHT_ROWS`, and a partition's polls end
        // every 128 batches, DataFusion's cooperative scan, so a stop is seen within its run)
        let table = |batches: i64, rows: i64| -> anyhow::Result<Arc<datafusion::datasource::MemTable>> {
            let batch = |at: i64| RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from_iter_values(at * rows..(at + 1) * rows)) as ArrayRef]);
            let parts = (0..4).map(|p| (0..batches).map(|b| batch(p * batches + b)).collect::<Result<Vec<_>, _>>()).collect::<Result<Vec<_>, _>>()?;
            Ok(Arc::new(datafusion::datasource::MemTable::try_new(schema.clone(), parts)?))
        };
        let udf = |name: &str, f: Arc<dyn Fn(usize) -> datafusion::error::Result<ArrayRef> + Send + Sync>| {
            create_udf(name, vec![DataType::Int64], DataType::Utf8, Volatility::Volatile, Arc::new(move |args: &[ColumnarValue]| {
                let n = match &args[0] { ColumnarValue::Array(a) => a.len(), ColumnarValue::Scalar(_) => 1 };
                f(n).map(ColumnarValue::Array)
            }))
        };
        let calls = Arc::new(AtomicUsize::new(0));
        let c = calls.clone();
        let ctx = datafusion::prelude::SessionContext::new_with_config(datafusion::prelude::SessionConfig::new().with_target_partitions(4));
        ctx.register_table("heavy", table(1_000, 30)?)?;
        ctx.register_table("light", table(1, 1)?)?;
        ctx.register_udf(udf("at", Arc::new(|n| Ok(Arc::new(StringArray::from(vec![std::thread::current().name().unwrap_or("?").to_string(); n])) as ArrayRef))));
        ctx.register_udf(udf("slow", Arc::new(move |n| {
            std::thread::sleep(Duration::from_millis(1)); // (a batch's work, which keeps its thread)
            c.fetch_add(1, Relaxed);
            Ok(Arc::new(StringArray::from(vec!["x"; n])) as ArrayRef)
        })));
        ctx.register_udf(udf("boom", Arc::new(|_| panic!("a partition's own panic"))));
        let plan = |sql: &'static str| {
            let ctx = ctx.clone();
            async move { anyhow::Ok(ctx.sql(sql).await?.create_physical_plan().await?) }
        };
        let threads = |batches: Vec<RecordBatch>| batches.iter().flat_map(|b| b.column(0).as_string::<i32>().iter().flatten().map(String::from).collect::<Vec<_>>()).collect::<std::collections::BTreeSet<_>>();

        let (heavy, light) = (plan("SELECT DISTINCT at(v) FROM heavy").await?, plan("SELECT DISTINCT at(v) FROM light").await?);
        assert!(!super::light(&heavy) && super::light(&light));
        assert_eq!(threads(super::collect(heavy, ctx.task_ctx()).await?), ["pondra-query".to_string()].into(), "a heavy plan's partitions run on the queries' runtime");
        assert!(!threads(super::collect(light, ctx.task_ctx()).await?).contains("pondra-query"), "a light plan's run where its query runs");

        // (its partitions start on the queries' runtime with no wait left on the node's, whose own work waits behind none of it)
        let node = tokio::runtime::Handle::current().metrics();
        // (counted once the light run's tasks on this runtime have ended: one may still be ending as its collect returns, and
        // ending before the count below would read it one short, 12-21 on #1949's CI)
        let mut before = node.num_alive_tasks();
        for _ in 0..100 {
            tokio::time::sleep(Duration::from_millis(10)).await;
            match node.num_alive_tasks() {
                n if n == before => break,
                n => before = n,
            }
        }
        let run = tokio::spawn(super::collect(plan("SELECT count(slow(v)) FROM heavy").await?, ctx.task_ctx())); // (4,000 batches, 1 ms each, 4 at a time: a second)
        let t0 = Instant::now();
        tokio::spawn(tokio::time::sleep(Duration::from_millis(20))).await?; // (the node's own work: a heartbeat's answer)
        assert!(t0.elapsed() < Duration::from_millis(500), "the node's work waited {:?} behind a run", t0.elapsed());
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(calls.load(Relaxed) > 0, "its partitions run");
        let alive = node.num_alive_tasks();
        assert!(alive <= before + 1, "the run is the node's runtime's one task, no wait for each of its partitions: {alive} alive, {before} before it");
        run.abort();
        tokio::time::sleep(Duration::from_millis(400)).await; // (the polls under way end, at most 128 batches each)
        let stopped = calls.load(Relaxed);
        tokio::time::sleep(Duration::from_millis(600)).await;
        assert_eq!(calls.load(Relaxed), stopped, "a run that went still ran");
        assert!(stopped < 4_000, "it ran to its end ({stopped} batches) before it went");

        let failed = tokio::spawn(super::collect(plan("SELECT count(boom(v)) FROM heavy").await?, ctx.task_ctx())).await;
        assert!(failed.is_err_and(|e| e.is_panic()), "a partition's panic is its query's");
        Ok(())
    }

    /// An answer's error that finds its two parts taken (the door slow) comes after them, with its code (`Why`), never as
    /// only "stopped before its end".
    #[tokio::test]
    async fn an_error_that_finds_the_parts_full_comes_after_them_with_its_code() {
        use super::*;
        use futures::StreamExt;
        let batch = RecordBatch::try_from_iter([("v", Arc::new(datafusion::arrow::array::Int64Array::from(vec![1, 2])) as _)]).unwrap();
        let (tx, rx) = tokio::sync::mpsc::channel(2);
        let why = Why::default();
        for _ in 0..2 {
            tx.try_send(Ok(crate::answer::Part::Rows(batch.clone()))).unwrap();
        }
        tell(&tx, &why, crate::codes::coded("22P02", "invalid input syntax for type bigint: \"x\""));
        drop(tx);
        let got: Vec<Result<RecordBatch>> = fed(batch.schema(), rx, why, None).batches().collect().await;
        assert_eq!(got.len(), 3);
        assert!(got[..2].iter().all(|b| b.as_ref().is_ok_and(|b| b.num_rows() == 2)));
        let e = got[2].as_ref().expect_err("the plan's error, last");
        assert_eq!(crate::codes::of(e), "22P02", "{e:#}");
    }

    /// A capped plan (`MAX_ROWS`) gives one row more than its cap, so its answer is known to be cut; a cap past its rows
    /// gives them all, and a statement's plan takes none.
    #[tokio::test]
    async fn a_capped_plan_stops_one_row_past_its_cap() -> anyhow::Result<()> {
        use super::*;
        let ctx = datafusion::prelude::SessionContext::new();
        let rows = |cap: Option<u64>, sql: &'static str| {
            let ctx = ctx.clone();
            async move {
                let state = ctx.state();
                let plan = capped(state.create_logical_plan(sql).await?, cap)?;
                let batches = datafusion::prelude::DataFrame::new(state, plan).collect().await?;
                anyhow::Ok(batches.iter().map(|b| b.num_rows()).sum::<usize>())
            }
        };
        assert_eq!(rows(Some(3), "SELECT v FROM generate_series(1, 100) AS g(v) ORDER BY v DESC").await?, 4);
        assert_eq!(rows(Some(500), "SELECT v FROM generate_series(1, 100) AS g(v)").await?, 100);
        assert_eq!(rows(None, "SELECT v FROM generate_series(1, 100) AS g(v)").await?, 100);
        let set = ctx.state().create_logical_plan("SET datafusion.execution.batch_size = 100").await?;
        assert!(matches!(capped(set, Some(3))?, datafusion::logical_expr::LogicalPlan::Statement(_)), "a statement's plan as it is");
        Ok(())
    }

    /// The rule as SQL, kept as the frame's oracle: `newest_frame` must read as this does.
    fn newest_of_sql(meta: &crate::store::TableMeta, parts: &[String]) -> String {
        use super::*;
        let q = |c: &str| crate::text::quoted(c);
        let cols = |p: &str| meta.columns().map(|(c, _)| format!("{p}{}", q(c))).collect::<Vec<_>>().join(", ");
        let [only] = parts else {
            let keys = meta.key.iter().map(|k| q(k)).collect::<Vec<_>>().join(", ");
            let on = meta.key.iter().map(|k| format!("s.{} = n.{}", q(k), q(k))).collect::<Vec<_>>().join(" AND ");
            let place = q("__part");
            let tagged = |what: &str, parts: &[String]| parts.iter().enumerate().map(|(i, p)| format!("SELECT {what}, {i} AS {place} FROM \"{p}\"")).collect::<Vec<_>>().join(" UNION ALL ");
            let rows = tagged(&cols(""), parts);
            let newest = format!("SELECT {keys}, min({place}) AS {place} FROM ({}) GROUP BY {keys}", tagged(&keys, &parts[..parts.len() - 1]));
            return format!("SELECT {} FROM (SELECT {} FROM ({rows}) s LEFT ANTI JOIN ({newest}) n ON {on} AND n.{place} < s.{place}){}", cols(""), cols("s."), live(meta));
        };
        format!("SELECT {} FROM \"{only}\"{}", cols(""), live(meta))
    }

    /// An upsert table's parts read as each key's row from the newest part that has it (`newest_frame`), a deleted one left
    /// out, with one part or four; and a filter on the key reaches every part's scan, through the join and the grouping.
    #[tokio::test]
    async fn an_upsert_tables_parts_read_as_each_keys_newest_row() -> anyhow::Result<()> {
        use super::*;
        use crate::store::TableMeta;
        let mut meta = TableMeta::with_columns(vec![("id".into(), "Int64".into()), ("v".into(), "Utf8".into()), ("_deleted".into(), "Boolean".into())]);
        meta.key = vec!["id".into()];
        let ctx = crate::engine::session(datafusion::prelude::SessionConfig::new(), Arc::new(datafusion::execution::runtime_env::RuntimeEnv::default()));
        let parts = [
            "(1, 'p0', false), (2, 'p0', true)",               // (the newest: the log's tail)
            "(2, 'p1', false), (3, 'p1', false)",
            "(1, 'p2', false), (3, 'p2', false), (4, 'p2', false)",
            "(4, 'p3', false), (5, 'p3', false)",              // (the oldest)
        ];
        for (i, rows) in parts.iter().enumerate() {
            ctx.sql(&format!("CREATE TABLE p{i} AS SELECT * FROM (VALUES {rows}) AS t(id, v, \"_deleted\")")).await?.collect().await?;
        }
        let names: Vec<String> = (0..parts.len()).map(|i| format!("p{i}")).collect();
        let frames = |names: Vec<String>| {
            let ctx = &ctx;
            async move {
                let mut out = vec![];
                for n in &names {
                    out.push(ctx.table(n.as_str()).await?);
                }
                anyhow::Ok(out)
            }
        };
        let cell = |b: &datafusion::arrow::record_batch::RecordBatch, c: usize, r: usize| datafusion::arrow::util::display::array_value_to_string(b.column(c), r).unwrap_or_default();
        let rows = |df: DataFrame| {
            let ctx = &ctx;
            async move {
                let out = ctx.read_table(df.into_view())?.select(vec![col("id"), col("v")])?.sort(vec![col("id").sort(true, true)])?.collect().await?;
                anyhow::Ok(out.iter().flat_map(|b| (0..b.num_rows()).map(move |r| format!("{}:{}", cell(b, 0, r), cell(b, 1, r)))).collect::<Vec<_>>())
            }
        };
        assert_eq!(rows(newest_frame(&meta, frames(names.clone()).await?)?).await?, ["1:p0", "3:p1", "4:p2", "5:p3"], "each key's newest row; 2's newest is a delete");
        assert_eq!(rows(newest_frame(&meta, frames(names[1..2].to_vec()).await?)?).await?, ["2:p1", "3:p1"], "one part reads as itself");
        let keyed = ctx.read_table(newest_frame(&meta, frames(names.clone()).await?)?.into_view())?.filter(col("id").in_list(vec![lit(3i64), lit(4i64)], false))?;
        let plan = keyed.explain(false, false)?.collect().await?;
        let shown = datafusion::arrow::util::pretty::pretty_format_batches(&plan)?.to_string();
        let logical = shown.split("physical_plan").next().unwrap_or_default();
        let lines: Vec<&str> = logical.lines().collect();
        let filtered = lines.windows(2).filter(|w| w[0].contains("Filter:") && w[0].contains("Int64(3)") && w[1].contains("TableScan:")).count();
        assert_eq!(filtered, 7, "the key filter right above all 7 scans (4 parts' rows, 3 newer parts' keys):\n{shown}");
        Ok(())
    }

    /// A table's live rows: `live`'s filter reads `"_deleted"` as the column it is, so the deleted row is left out.
    #[tokio::test]
    async fn live_rows_leave_out_the_deleted_ones() -> anyhow::Result<()> {
        use super::*;
        use crate::store::TableMeta;
        use datafusion::arrow::array::{ArrayRef, BooleanArray, Int64Array, StringArray};
        let mut meta = TableMeta::with_columns(vec![("id".into(), "Int64".into()), ("v".into(), "Utf8".into()), ("_deleted".into(), "Boolean".into())]);
        meta.key = vec!["id".into()];
        let ctx = crate::engine::session(datafusion::prelude::SessionConfig::new(), Arc::new(datafusion::execution::runtime_env::RuntimeEnv::default()));
        let rows = RecordBatch::try_from_iter([
            ("id", Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef),
            ("v", Arc::new(StringArray::from(vec!["kept", "gone"])) as ArrayRef),
            ("_deleted", Arc::new(BooleanArray::from(vec![false, true])) as ArrayRef),
        ])?;
        ctx.register_batch("p0", rows)?;
        let df = ctx.table("p0").await?;
        let read = live_frame(&meta, df)?.collect().await?;
        let ids: Vec<i64> = read.iter().flat_map(|b| b.column(0).as_any().downcast_ref::<Int64Array>().expect("ids").values().to_vec()).collect();
        assert_eq!(ids, [1], "the deleted row left out");
        Ok(())
    }

    /// `newest_frame` reads as `newest_of_sql` does, with the same rows and the same plans, for 1, 2 and 5 parts, with and
    /// without a tail (the log's rows, first and newest, as `newest_rows` makes it), and with and without a filter on the key.
    #[tokio::test]
    async fn newest_frame_reads_and_plans_as_its_sql() -> anyhow::Result<()> {
        use super::*;
        use crate::store::TableMeta;
        let mut meta = TableMeta::with_columns(vec![("id".into(), "Int64".into()), ("v".into(), "Utf8".into()), ("_deleted".into(), "Boolean".into())]);
        meta.key = vec!["id".into()];
        let session = || crate::engine::session(datafusion::prelude::SessionConfig::new(), Arc::new(datafusion::execution::runtime_env::RuntimeEnv::default()));
        let ctx = session();
        for i in 0..5 {
            ctx.sql(&format!("CREATE TABLE p{i} AS SELECT * FROM (VALUES ({i}, 'p', false), (9, 'q', true)) AS t(id, v, \"_deleted\")")).await?.collect().await?;
        }
        // (the log's raw rows: key 1 twice, the later one (`_ord` 2) its newest; key 4 deleted, shadowing the parts' 4)
        ctx.sql("CREATE TABLE tail_raw AS SELECT * FROM (VALUES (1, 't1', false, CAST(1 AS BIGINT)), (1, 't2', false, CAST(2 AS BIGINT)), (4, 'gone', true, CAST(3 AS BIGINT))) AS t(id, v, \"_deleted\", \"_ord\")").await?.collect().await?;
        let is_view_alias = |l: &str| l.strip_prefix("SubqueryAlias: ").is_some_and(|v| v == "__tail" || (v.len() == 4 && v.starts_with("__f") && v.as_bytes()[3].is_ascii_digit()));
        // (the views' aliases aside, and `__f<digit>` read as `p<digit>`, each line trimmed)
        let norm = |plan: &str| -> Vec<String> { plan.lines().map(str::trim).filter(|l| !is_view_alias(l)).map(|l| l.replace("__f", "p")).collect() };
        for k in [1usize, 2, 5] {
            for tailed in [false, true] {
                for keyed in [false, true] {
                    let mut ps = vec![];
                    if tailed {
                        // (as `newest_rows` makes the tail's frame: `latest_sql` over `__tail`, in its own context)
                        let tail_ctx = session();
                        tail_ctx.register_table("__tail", ctx.table("tail_raw").await?.into_view())?;
                        ps.push(tail_ctx.sql(&latest_sql(&meta, "__tail", false, true)).await?);
                    }
                    for i in 0..k {
                        ps.push(ctx.table(format!("p{i}")).await?);
                    }
                    // (the SQL route: every part a view in another context, as `newest_rows` had them)
                    let aux = session();
                    let mut names = vec![];
                    for (i, f) in ps.iter().enumerate() {
                        aux.register_table(format!("__f{i}").as_str(), f.clone().into_view())?;
                        names.push(format!("__f{i}"));
                    }
                    let by_sql = aux.sql(&newest_of_sql(&meta, &names)).await?;
                    let by_frame = newest_frame(&meta, ps)?;
                    let outer = |df: DataFrame| -> anyhow::Result<DataFrame> {
                        let d = ctx.read_table(df.into_view())?;
                        Ok(if keyed { d.filter(col("id").in_list(vec![lit(3i64), lit(4i64)], false))? } else { d })
                    };
                    let (a, b) = (outer(by_sql)?, outer(by_frame)?);
                    let what = format!("k={k} tailed={tailed} keyed={keyed}");
                    let sorted = |df: DataFrame| -> anyhow::Result<DataFrame> { Ok(df.sort(vec![col("id").sort(true, true)])?) };
                    let ra = datafusion::arrow::util::pretty::pretty_format_batches(&sorted(a.clone())?.collect().await?)?.to_string();
                    let rb = datafusion::arrow::util::pretty::pretty_format_batches(&sorted(b.clone())?.collect().await?)?.to_string();
                    let la = a.clone().into_optimized_plan()?.display_indent().to_string();
                    let lb = b.clone().into_optimized_plan()?.display_indent().to_string();
                    let pa = datafusion::physical_plan::displayable(a.create_physical_plan().await?.as_ref()).indent(false).to_string();
                    let pb = datafusion::physical_plan::displayable(b.create_physical_plan().await?.as_ref()).indent(false).to_string();
                    assert_eq!(ra, rb, "{what}: the same rows");
                    // (a cast to the type a column has says that a union's column may be NULL where this part's can't: the two merge it
                    // into the projection under it in two ways)
                    let uncast = |plan: &str| plan.replace("CAST(", "").replace(" AS Utf8)", "").replace(" AS Boolean)", "");
                    assert_eq!(uncast(&pa), uncast(&pb), "{what}: the same physical plan\nSQL:\n{pa}\nframe:\n{pb}");
                    // (with a tail, the SQL's view of the tail's frame kept its projection apart from the part's tag, which the frame's
                    // plan merges into one: the physical plans above are the same either way)
                    if !tailed {
                        assert_eq!(norm(la.as_str()), norm(lb.as_str()), "{what}: the same logical plan, up to aliases\nSQL:\n{la}\nframe:\n{lb}");
                    }
                }
            }
        }
        Ok(())
    }

    /// A read of a keyed table's log takes each key's newest row, its NULLs and BOOLEANs with it, as one row held (`first_rows`): not
    /// each column's newest value beside its own copy of the order, `_deleted`'s folded a key at a time.
    #[tokio::test]
    async fn a_fold_of_the_log_holds_each_keys_newest_row() -> anyhow::Result<()> {
        use super::*;
        use crate::store::TableMeta;
        let mut meta = TableMeta::with_columns(["k Int64", "b Boolean", "s Utf8", "_deleted Boolean"].map(|c| c.split_once(' ').map(|(c, t)| (c.into(), t.into())).unwrap()).to_vec());
        meta.key = vec!["k".into()];
        let ctx = crate::engine::session(datafusion::prelude::SessionConfig::new(), Arc::new(datafusion::execution::runtime_env::RuntimeEnv::default()));
        ctx.sql("CREATE TABLE raw AS SELECT * FROM (VALUES (1, true, 'x', NULL, 1), (1, NULL, 'y', false, 5), (2, false, 'x', true, 2), (2, true, NULL, NULL, 6), \
            (3, true, 'x', false, 3), (3, false, 'z', false, 7), (4, true, 'x', false, 4), (4, true, 'x', true, 8)) AS t(k, b, s, \"_deleted\", \"_ord\")").await?.collect().await?;
        let read = ctx.sql(&latest_sql(&meta, "raw", true, false)).await?;
        let plan = datafusion::physical_plan::displayable(read.clone().create_physical_plan().await?.as_ref()).indent(false).to_string();
        assert!(plan.contains("FirstRowsExec: each") && !plan.contains("AggregateExec"), "{plan}");
        let rows = datafusion::arrow::util::pretty::pretty_format_batches(&read.collect().await?)?.to_string();
        let rows: Vec<String> = rows.lines().skip(3).filter(|l| l.starts_with('|')).map(|l| l.replace(' ', "")).collect();
        assert_eq!(rows, ["|1||y|false|", "|2|true|||", "|3|false|z|false|"]);
        Ok(())
    }

    /// A view's partial DECIMAL sums add up in the type its table keeps, however many files and log rows it has: its sum
    /// keeps that type, and its average (`pondra_avg_of`) the query's places (11-08 audit M2; the train's `sums` found a
    /// view's average at 6 places once its rows were in more than one file).
    #[tokio::test]
    async fn a_views_merged_decimal_sum_keeps_its_type() -> anyhow::Result<()> {
        use super::*;
        use crate::store::TableMeta;
        let mut meta = TableMeta::with_columns(vec![("k".into(), "Int64".into()), ("__sum_1".into(), "Decimal128(25, 2)".into()), ("__count_2".into(), "Int64".into())]);
        meta.key = vec!["k".into()];
        meta.merge = [("__sum_1".to_string(), "sum".to_string()), ("__count_2".to_string(), "count".to_string())].into_iter().collect();
        let ctx = crate::engine::session(datafusion::prelude::SessionConfig::new(), Arc::new(datafusion::execution::runtime_env::RuntimeEnv::default()));
        ctx.sql("CREATE TABLE raw AS SELECT * FROM (VALUES (1, CAST(1.00 AS DECIMAL(25, 2)), 1), (1, CAST(4.00 AS DECIMAL(25, 2)), 2), (2, CAST(5.55 AS DECIMAL(25, 2)), 1)) AS t(k, \"__sum_1\", \"__count_2\")").await?.collect().await?;
        let merged = ctx.sql(&latest_sql(&meta, "raw", true, false)).await?;
        assert_eq!(merged.schema().field_with_name(None, "__sum_1")?.data_type().to_string(), "Decimal128(25, 2)");
        ctx.register_table("merged", merged.into_view())?;
        let out = ctx.sql("SELECT k, CAST(pondra_avg_of(\"__sum_1\", \"__count_2\") AS VARCHAR) AS a FROM merged ORDER BY k").await?.collect().await?;
        let a = |r: usize| datafusion::arrow::util::display::array_value_to_string(out[0].column(1), r);
        assert_eq!((a(0)?, a(1)?), ("1.666666666666667".into(), "5.550000000000000".into()), "the query's 15 places, as avg of a DECIMAL(15, 2)");
        Ok(())
    }

    /// A statement reads the tables and views it names, as DataFusion's parse refers to them (`named_records`), and plans
    /// as it did when every table was scanned and its words matched (`session_reading`'s scan, the oracle): over schemas,
    /// quoted, mixed-case and `-` names, a CTE named like a table, a word in a string, subqueries, views over views and a
    /// staged table named quoted. Only what it reads is registered, where the scan registered every word's table.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_statement_reads_the_tables_it_names_and_plans_as_the_scan_did() -> anyhow::Result<()> {
        async move { // (planned as the node's own work)
            use super::*;
            use crate::ddl::{apply, Ddl};
            use crate::store::Lake;
            let dir = std::env::temp_dir().join(format!("pondra-named-{}", uuid::Uuid::new_v4()));
            let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
            let node = &crate::auth::Principal::node().scope;
            apply(&lake, Ddl::CreateSchema { name: "s".into(), if_not_exists: false, defaults: Default::default() }, &crate::auth::Principal::node()).await?;
            for t in ["a", "b", "s.c", "MiXed", "x-y", "unused", "a$new-0123abcd", "s.c$new-0123abcd"] {
                crate::write::create_table(&lake, t, r#"{"columns": [["x", "Int64"]]}"#).await?;
            }
            let view = |name: &str, sql: &str| Ddl::CreateView { name: name.into(), sql: sql.into(), replace: false, facts: None, text: None, about: vec![] };
            apply(&lake, view("v", "SELECT x FROM a"), &crate::auth::Principal::node()).await?;
            apply(&lake, view("w", "SELECT v.x FROM v JOIN b ON v.x = b.x"), &crate::auth::Principal::node()).await?;
            let registered = |ctx: &SessionContext| -> std::collections::BTreeSet<String> {
                let c = ctx.catalog(&crate::ddl::lake_name(&lake)).expect("the lake's catalog");
                c.schema_names().into_iter().filter(|s| s != "information_schema").flat_map(|s| {
                    let schema = c.schema(&s).expect("listed");
                    schema.table_names().into_iter().map(move |t| if s == crate::text::PUBLIC { t } else { format!("{s}.{t}") })
                }).collect()
            };
            let cases: [(&str, &[&str]); 9] = [
                ("SELECT * FROM a", &["a"]),
                ("SELECT * FROM a JOIN s.c ON a.x = c.x", &["a", "s.c"]),
                ("SELECT * FROM \"MiXed\"", &["MiXed"]),
                ("SELECT * FROM \"x-y\"", &["x-y"]),
                ("SELECT * FROM w", &["a", "b", "v", "w"]),
                ("WITH a AS (SELECT 1 AS x) SELECT * FROM a", &[]),
                ("SELECT x FROM b WHERE 'unused' <> 'a'", &["b"]),
                ("SELECT (SELECT count(*) FROM b) AS n FROM a WHERE x IN (SELECT x FROM s.c)", &["a", "b", "s.c"]),
                ("SELECT * FROM \"a$new-0123abcd\"", &["a$new-0123abcd"]),
            ];
            for (sql, names) in cases {
                let (named, scanned) = (session_for(&lake, sql, "", None, node).await?, session_reading(&lake, sql, None, "", None, crate::txn::repeatable(), true, node).await?);
                let (mine, theirs) = (registered(&named), registered(&scanned));
                assert_eq!(mine, names.iter().map(|n| n.to_string()).collect(), "{sql}: what it registered");
                assert!(mine.is_subset(&theirs), "{sql}: {mine:?} beyond the scan's {theirs:?}");
                let answer = |ctx: SessionContext| async move {
                    let batches = crate::engine::sql(&ctx, sql).await?.collect().await?;
                    anyhow::Ok(datafusion::arrow::util::pretty::pretty_format_batches(&batches)?.to_string())
                };
                assert_eq!(answer(named).await?, answer(scanned).await?, "{sql}: the answer");
            }
            // (a table named unquoted as it is called, and looked up by that name after: `views::join`)
            let ctx = session_for(&lake, "SELECT x FROM MiXed, b", "", None, node).await?;
            assert!(ctx.table(table_ref("MiXed")).await.is_ok() && ctx.table(table_ref("b")).await.is_ok(), "{:?}", registered(&ctx));
            // (what it names, `mentioned.rs`: a system column named gives the tables theirs, one only in a string gives none;
            // a listing reads every table; a staged table is read where its name is written quoted, in a schema too)
            let width = |sql: &'static str| { let lake = &lake; async move { anyhow::Ok(session_for(lake, sql, "", None, node).await?.table(table_ref("a")).await?.schema().fields().len()) } };
            assert_eq!((width("SELECT _row_id FROM a").await?, width("SELECT x FROM a WHERE '_row_id' <> 'x'").await?), (1 + crate::text::NAMES.len(), 1));
            let listing = session_for(&lake, "SELECT table_name FROM information_schema.tables", "", None, node).await?;
            assert!(registered(&listing).is_superset(&["a", "unused", "s.c"].map(String::from).into()), "{:?}", registered(&listing));
            let staged = session_for(&lake, "SELECT * FROM \"s\".\"c$new-0123abcd\"", "", None, node).await?;
            assert_eq!(registered(&staged), ["s.c$new-0123abcd".to_string()].into());
            let unparsed = "SELECT * FROM a WHERE x = ANY(:list"; // (the parser doesn't take it: every table, as before)
            let ctx = session_for(&lake, unparsed, "", None, node).await?;
            assert!(registered(&ctx).contains("a") && !registered(&ctx).contains("b"), "{:?}", registered(&ctx));
            // (a door's query: what it names read from its parse handed down, not from its text (`session_parsed`); with none
            // handed, from its text's parse, made once and left for its plan)
            let handed = std::sync::OnceLock::from(Arc::new(crate::parsed::generic("SELECT * FROM b")));
            assert_eq!(registered(&session_parsed(&lake, "SELECT * FROM a", &handed, node).await?), ["b".to_string()].into(), "the parse handed down");
            let none = std::sync::OnceLock::new();
            assert_eq!(registered(&session_parsed(&lake, "SELECT * FROM a", &none, node).await?), ["a".to_string()].into(), "its text's");
            assert!(none.get().is_some_and(|p| p.is_ok()), "its parse, left for its plan");
            // (a text that doesn't begin as a query's: no parse made here, and DataFusion parses it, as it did; or its door's,
            // where its door made one, as `kept_query` takes it)
            let explain = std::sync::OnceLock::new();
            assert!(registered(&session_parsed(&lake, "EXPLAIN SELECT * FROM a", &explain, node).await?).contains("a"));
            assert!(explain.get().is_none(), "no parse made for nothing");
            let (nested, doors) = ("(SELECT * FROM b)", std::sync::OnceLock::new());
            let (ctx, kept) = crate::context::scope(async { let kept = crate::parsed::shared(nested); (session_parsed(&lake, nested, &doors, node).await, kept) }).await;
            assert_eq!(registered(&ctx?), ["b".to_string()].into());
            assert!(doors.get().is_some_and(|p| Arc::ptr_eq(p, &kept)), "its door's parse, none made here");
            lake.cat.close().await?;
            let _ = std::fs::remove_dir_all(&dir);
            Ok(())
        }
        .await
    }
    /// A lake attached as `ext` is read for what a statement names there (`mentioned.rs`): `ext.t`, `ext.s.u`, a view of it
    /// and the tables that view reads. A statement that names it only in a string reads nothing of it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_attached_lake_is_read_for_what_a_statement_names_there() -> anyhow::Result<()> {
        async move {
            use super::*;
            use crate::ddl::{apply, Ddl};
            use std::collections::BTreeSet;
            let open = |tag: &'static str| async move {
                let dir = std::env::temp_dir().join(format!("pondra-{tag}-{}", uuid::Uuid::new_v4()));
                anyhow::Ok((crate::store::Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?, dir))
            };
            let ((lake, here), (other, there)) = (open("here").await?, open("there").await?);
            let (node, me) = (&crate::auth::Principal::node().scope, &crate::auth::Principal::node());
            apply(&other, Ddl::CreateSchema { name: "s".into(), if_not_exists: false, defaults: Default::default() }, me).await?;
            for t in ["t", "s.u", "under", "unused"] {
                crate::write::create_table(&other, t, r#"{"columns": [["x", "Int64"]]}"#).await?;
            }
            apply(&other, Ddl::CreateView { name: "w".into(), sql: "SELECT x FROM under".into(), replace: false, facts: None, text: None, about: vec![] }, me).await?;
            lake.attach("ext", other.clone())?;
            let read = |sql: &'static str| {
                let lake = &lake;
                async move {
                    let ctx = session_for(lake, sql, "", None, node).await?;
                    let Some(c) = ctx.catalog("ext") else { return anyhow::Ok(BTreeSet::new()) };
                    anyhow::Ok(c.schema_names().into_iter().flat_map(|s| {
                        let schema = c.schema(&s).expect("listed");
                        schema.table_names().into_iter().map(move |t| crate::text::join(&s, &t))
                    }).collect::<BTreeSet<String>>())
                }
            };
            let set = |n: &[&str]| n.iter().map(|s| s.to_string()).collect::<BTreeSet<String>>();
            assert_eq!(read("SELECT * FROM ext.t").await?, set(&["t"]));
            assert_eq!(read("SELECT * FROM ext.s.u JOIN ext.T ON true").await?, set(&["s.u", "t"]), "as written, whatever its case");
            assert_eq!(read("SELECT * FROM ext.w").await?, set(&["under", "w"]), "a view of it, and what the view reads");
            assert_eq!(read("SELECT 'ext.t' AS s").await?, set(&[]), "a word in a string reads nothing there");
            lake.cat.close().await?;
            other.cat.close().await?;
            let _ = (std::fs::remove_dir_all(&here), std::fs::remove_dir_all(&there));
            Ok(())
        }
        .await
    }
    /// What a statement pays for its session, part by part (step 8's session tiers): a measure run by hand, never a check.
    /// `cargo test --release --lib what_a_session_costs -- --ignored --nocapture`
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore]
    async fn what_a_session_costs() -> anyhow::Result<()> {
        async move {
            use super::*;
            let dir = std::env::temp_dir().join(format!("pondra-costs-{}", uuid::Uuid::new_v4()));
            let lake = crate::store::Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
            crate::write::create_table(&lake, "kv", r#"{"columns": [["k", "Int64"], ["v", "Utf8"]]}"#).await?;
            let scope = crate::auth::Principal::node().scope;
            const N: u32 = 4000;
            macro_rules! took {
                ($body:expr) => {{
                    for _ in 0..N / 4 {
                        $body;
                    }
                    let t = std::time::Instant::now();
                    for _ in 0..N {
                        $body;
                    }
                    t.elapsed().as_secs_f64() * 1e6 / N as f64
                }};
            }
            for round in ["a lake with no functions of its own", "a lake with 20 Python and 5 Flight functions"] {
                if round.contains("Python") {
                    let mut puts = vec![];
                    for i in 0..20 {
                        let r = serde_json::json!({"kind": "macro", "params": [{"name": "x", "type": "BIGINT"}], "language": "python", "body": "return x", "returns": "BIGINT"});
                        puts.push((crate::routines::key(&format!("py{i}")), serde_json::to_vec(&r)?));
                    }
                    for i in 0..5 {
                        let f = serde_json::json!({"flight": "http://127.0.0.1:1", "args": ["Int64"], "returns": "Int64"});
                        puts.push((format!("f/fl{i}"), serde_json::to_vec(&f)?)); // (a Flight function's record, `udf.rs`)
                    }
                    lake.cat.commit(puts, &[]).await?;
                    tokio::time::sleep(std::time::Duration::from_millis(1100)).await; // (the Flight functions' list is kept a second)
                }
                let ctx = lake.session();
                let session = took!({ let _ = lake.session(); });
                let state = took!({ let _ = lake.sessions.lock().unwrap().get(&lake.partitions()).cloned(); });
                // (the mentioned tier: Flight's, Python's and the installed extensions' functions, every one and none of them)
                let (none, every) = (crate::engine::Calls { named: &|_| false, every: false }, crate::engine::Calls { named: &|_| false, every: true });
                let sets: Vec<_> = crate::registry::get().section::<crate::engine::Functions>().of_mentioned().collect();
                let all = took!({ for add in &sets { add(&lake, &ctx, &every).await? } });
                let bare = lake.session(); // (one that has none of them: a function it has already would stand in for a built-in, `Calls::names`)
                let unnamed = took!({ for add in &sets { add(&lake, &bare, &none).await? } });
                let one = took!({ let _ = session_for(&lake, "SELECT 1", "", None, &scope).await?; });
                // (the rest of `session_reading`'s own work for SELECT 1, part by part)
                let caught = took!({ let _r = lake.state::<crate::readings::Readings>()?.begin(); lake.caught_up().await? });
                let set = took!({ let _ = crate::set::apply(ctx.clone()).await?; });
                let records = took!({ let _ = named_records(&lake, &ctx, &["SELECT 1"], None, &scope).await?; });
                let schemas = took!({ let _ = crate::ddl::schemas(&lake).await?; lake.cat.settle().await? });
                let point = "SELECT v FROM kv WHERE k = 1";
                let read = took!({ let _ = session_for(&lake, point, "", None, &scope).await?; });
                let planned = took!({ let ctx = session_for(&lake, point, "", None, &scope).await?; crate::engine::sql(&ctx, point).await?.create_physical_plan().await?; });
                println!("{round}, µs per statement:\n  lake.session() {session:.1} (its state's copy {state:.1}; its catalog and the lake's functions {:.1})\n  the lake's users' functions: every one {all:.1}, none of them named {unnamed:.1}\n  session_for: SELECT 1 {one:.1}, a point read {read:.1}; planned {planned:.1}\n  in SELECT 1's: readings and caught up {caught:.1}, SET {set:.1}, its names' records {records:.1}, schemas and settle {schemas:.1}", session - state);
            }
            lake.cat.close().await?;
            let _ = std::fs::remove_dir_all(&dir);
            Ok(())
        }
        .await
    }

    /// A statement's session has the functions the lake's users made only where it may call them (`engine::Tier::Mentioned`):
    /// a Python function and a Flight one are in the session of a query that calls them, or reads a view that does, of one
    /// that lists the session's functions, and of anything but a query; and in no other, nor in the session the lake keeps.
    /// One with a built-in's name is in every statement's.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_statement_has_the_lakes_own_functions_it_names() -> anyhow::Result<()> {
        async move {
            use super::*;
            use datafusion::execution::FunctionRegistry;
            let url = format!("memory://named-functions-{}", uuid::Uuid::new_v4().simple());
            let lake = crate::store::Lake::open(&url, true, false, crate::node_state::NodeState::unhosted()).await?;
            crate::write::create_table(&lake, "kv", r#"{"columns": [["k", "Int64"], ["v", "Utf8"]]}"#).await?;
            let python = serde_json::json!({"kind": "macro", "params": [{"name": "x", "type": "BIGINT"}], "language": "python", "body": "return x", "returns": "BIGINT"});
            let flight = serde_json::json!({"flight": "http://127.0.0.1:1", "args": ["Int64"], "returns": "Int64"}); // (a Flight function's record, `udf.rs`)
            let view = serde_json::json!({"sql": "SELECT fl(k) AS f FROM kv"});
            let made = [(crate::routines::key("py"), python), ("f/fl".into(), flight.clone()), ("f/abs".into(), flight), ("q/v".into(), view)];
            lake.cat.commit(made.iter().map(|(k, v)| serde_json::to_vec(v).map(|v| (k.clone(), v))).collect::<Result<_, _>>()?, &[]).await?;
            let scope = crate::auth::Principal::node().scope;
            let has = |sql: &'static str| {
                let (lake, scope) = (lake.clone(), scope.clone());
                async move {
                    let ctx = session_for(&lake, sql, "", None, &scope).await?;
                    anyhow::Ok((ctx.udf("py").is_ok(), ctx.udf("fl").is_ok()))
                }
            };
            assert_eq!(has("SELECT v FROM kv WHERE k = 1").await?, (false, false), "a query that names neither");
            assert_eq!(has("SELECT py(k), FL(k) FROM kv").await?, (true, true), "one that calls both, whatever their case");
            assert_eq!(has("SELECT 'py(1)' AS s").await?, (false, false), "a name in a string calls nothing");
            assert_eq!(has("SELECT f FROM v").await?, (false, true), "a view that calls one");
            assert_eq!(has("SHOW FUNCTIONS").await?, (true, true), "a listing of the session's functions");
            assert_eq!(has("SELECT routine_name FROM information_schema.routines").await?, (true, true));
            assert_eq!(has("INSERT INTO kv SELECT 1, 'a'").await?, (true, true), "a write, which may plan what its text doesn't show");
            // (a statement's are its own: the session the lake keeps has none of them)
            assert!(lake.session().udf("py").is_err() && lake.session().udf("fl").is_err(), "nothing of a statement's is kept");
            // (a Flight function with a built-in's name stands in for it, named or not: no reading of a text rules a call out)
            let ctx = session_for(&lake, "SELECT 1", "", None, &scope).await?;
            assert_eq!(ctx.udf("abs")?.signature().volatility, datafusion::logical_expr::Volatility::Volatile, "the Flight function, in a statement that names no abs");
            lake.cat.close().await?;
            Ok(())
        }
        .await
    }

    /// A session is planned for the scope it is given, whoever the task is (`session_for`): one for nobody reads no table
    /// and lists none, even in the node's own work. And a session made without a scope sees nothing: a provider never falls
    /// back to whole (M8 piece 3; `pg_catalog`'s test: its catalog in such a session).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_session_sees_what_its_scope_may_and_one_without_a_scope_nothing() -> anyhow::Result<()> {
        async move {
            use super::*;
            use crate::rights::Scope;
            let dir = std::env::temp_dir().join(format!("pondra-scoped-{}", uuid::Uuid::new_v4()));
            let lake = crate::store::Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
            crate::write::create_table(&lake, "a", r#"{"columns": [["x", "Int64"]]}"#).await?;
            let rows = |ctx: SessionContext, sql: &'static str| async move {
                anyhow::Ok(crate::engine::sql(&ctx, sql).await?.collect().await?.iter().map(|b| b.num_rows()).sum::<usize>())
            };
            let (node, nobody) = (crate::auth::Principal::node().scope, Scope::nothing());
            assert_eq!(rows(session_for(&lake, "SELECT * FROM a", "", None, &node).await?, "SELECT * FROM a").await?, 0, "the node's own reads a");
            assert!(rows(session_for(&lake, "SELECT * FROM a", "", None, &nobody).await?, "SELECT * FROM a").await.is_err(), "nobody: no table a");
            let objects = "SELECT name FROM pondra.objects WHERE name = 'a'";
            assert_eq!(rows(session_for(&lake, objects, "", None, &node).await?, objects).await?, 1, "the node's own lists a");
            assert_eq!(rows(session_for(&lake, objects, "", None, &nobody).await?, objects).await?, 0, "nobody lists nothing");
            // (a session made without one: `Scope::of_session` is nothing, and the catalog it registers shows no table)
            let bare = lake.session();
            let s = Scope::of_session(bare.state_ref().read().config());
            assert!(!s.whole() && !s.sees(crate::rights::Object::Table("a")) && !s.shows_code(), "no scope: nothing");
            node.onto(&bare);
            assert!(Scope::of_session(bare.state_ref().read().config()).whole(), "given one: it");
            lake.cat.close().await?;
            let _ = std::fs::remove_dir_all(&dir);
            Ok(())
        }
        .await
    }
    /// A probe that reads no rows (`LIMIT 0`, `WHERE 1=0`, a join on FALSE) of a table its reader reads in part keeps its
    /// scan, where the columns are checked: refused, run or described, as the statement that reads rows is, never answered
    /// with every column's name and type (`KeepGuarded`, 11-09 audit M1). Of the columns it may read it answers no rows,
    /// and for a reader of the whole table the probe is still planned with no scan.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_probe_of_no_rows_is_refused_the_columns_its_reader_may_not_read() -> anyhow::Result<()> {
        async move {
            use super::*;
            use crate::rights::Scope;
            use crate::users::{Access, Grant, On};
            use datafusion::common::tree_node::TreeNode;
            use datafusion::logical_expr::LogicalPlan;
            let dir = std::env::temp_dir().join(format!("pondra-probe-{}", uuid::Uuid::new_v4()));
            let lake = crate::store::Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
            crate::write::create_table(&lake, "t", r#"{"columns": [["k", "Int64"], ["v", "Int64"]]}"#).await?;
            let ann = Scope::granted(Arc::new(Access::granted(vec![Grant { privilege: "select".into(), on: On::Table("t".into()), columns: vec!["v".into()], rows: None }])));
            let scans = |p: &LogicalPlan| p.exists(|n| Ok(matches!(n, LogicalPlan::TableScan(_)))).unwrap();
            let probes = ["SELECT * FROM t LIMIT 0", "SELECT * FROM t WHERE 1 = 0", "SELECT k FROM t WHERE false", "SELECT * FROM t a JOIN t b ON FALSE",
                "SELECT * FROM t JOIN (SELECT 1 AS x WHERE false) e ON true", "SELECT * FROM t WHERE EXISTS (SELECT 1 FROM t u LIMIT 0)"];
            for sql in probes {
                let ctx = session_for(&lake, sql, "", None, &ann).await?;
                let run = async { anyhow::Ok(crate::engine::sql(&ctx, sql).await?.collect().await?) }.await;
                assert!(run.as_ref().is_err_and(|e| format!("{e:#}").contains("permission denied")), "{sql} runs: {run:?}");
                let df = crate::engine::sql(&ctx, sql).await?;
                let told = described(&ctx, df.logical_plan());
                assert!(told.as_ref().is_err_and(|e| format!("{e:#}").contains("permission denied")), "{sql} described: {told:?}");
            }
            let own = ["SELECT v FROM t LIMIT 0", "SELECT v FROM t WHERE 1 = 0", "SELECT * FROM (SELECT v FROM t) WHERE 1 = 0", "SELECT a.v FROM t a JOIN t b ON FALSE",
                "SELECT t.v FROM t JOIN (SELECT 1 AS x WHERE false) e ON true"];
            for sql in own {
                let ctx = session_for(&lake, sql, "", None, &ann).await?;
                let df = crate::engine::sql(&ctx, sql).await?;
                let names: Vec<String> = described(&ctx, df.logical_plan())?.fields().iter().map(|f| f.name().clone()).collect();
                assert_eq!(names, ["v"], "{sql}");
                assert!(scans(&ctx.state().optimize(df.logical_plan())?), "{sql}: ann's keeps its scan");
                if !sql.contains("JOIN") {
                    let physical = datafusion::physical_plan::displayable(df.clone().create_physical_plan().await?.as_ref()).indent(false).to_string();
                    assert!(physical.contains("EmptyExec") && !physical.contains("DataSourceExec"), "{sql}: it reads nothing: {physical}");
                }
                assert_eq!(df.collect().await?.iter().map(|b| b.num_rows()).sum::<usize>(), 0, "{sql}");
            }
            // (and for a reader of the whole table, each probe is planned with no scan, as before)
            let node = crate::auth::Principal::node().scope;
            for sql in probes.into_iter().chain(own) {
                let ctx = session_for(&lake, sql, "", None, &node).await?;
                let df = crate::engine::sql(&ctx, sql).await?;
                let main = ctx.state().optimize(df.logical_plan())?;
                assert!(!scans(&main), "{sql}: a whole reader's has none: {}", main.display_indent());
            }
            lake.cat.close().await?;
            let _ = std::fs::remove_dir_all(&dir);
            Ok(())
        }
        .await
    }
    /// A table read under its reader's grant's filter on its rows (step 6 piece 5b, `row_scan`): the rows it keeps only, cut
    /// by a limit after it, counted and bounded from them; nothing the query asks of a row it hides is worked out, so no
    /// condition fails on one (L1's tests: a division by its zero, under a top-N of 16 columns too, and a cast of its text),
    /// though the table is read through a view of its files that works out the conditions given it (a renamed column's),
    /// or with Parquet's row filters on; the filter's columns are read for a reader granted others; EXPLAIN ANALYZE shows
    /// no count of hidden rows. A leakproof filter and one that isn't (offered to the files, or not) alike. A reader granted
    /// the table with no filter plans as before. (Each of the first two fails if the query's conditions or its limit are
    /// given to the scan under the filter.)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_filter_on_rows_shows_its_rows_only_and_nothing_fails_on_one_it_hides() -> anyhow::Result<()> {
        async move {
            use super::*;
            use crate::rights::Scope;
            use crate::users::{Access, Grant, On};
            use datafusion::arrow::record_batch::RecordBatch;
            async fn answer(lake: &crate::store::Lake, sql: &str, scope: &Scope) -> anyhow::Result<Vec<RecordBatch>> {
                let ctx = session_for(lake, sql, "", None, scope).await?;
                Ok(crate::engine::sql(&ctx, sql).await?.collect().await?)
            }
            // (with Parquet's filters worked out row by row as the files are read, a reader's setting: `ext::PARQUET_TUNING`)
            async fn pushed(lake: &crate::store::Lake, sql: &str, scope: &Scope) -> anyhow::Result<Vec<RecordBatch>> {
                let ctx = session_for(lake, sql, "", None, scope).await?;
                {
                    let state = ctx.state_ref();
                    let mut state = state.write();
                    let parquet = &mut state.config_mut().options_mut().execution.parquet;
                    (parquet.pushdown_filters, parquet.reorder_filters) = (true, true);
                }
                Ok(crate::engine::sql(&ctx, sql).await?.collect().await?)
            }
            async fn text(lake: &crate::store::Lake, sql: &str, scope: &Scope) -> anyhow::Result<String> {
                Ok(datafusion::arrow::util::pretty::pretty_format_batches(&answer(lake, sql, scope).await?)?.to_string())
            }
            let count = |b: &[RecordBatch]| b.iter().map(|b| b.num_rows()).sum::<usize>();
            let dir = std::env::temp_dir().join(format!("pondra-rows-{}", uuid::Uuid::new_v4()));
            let lake = crate::store::Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
            let wide: String = (5..16).map(|i| format!(r#", ["c{i}", "Int64"]"#)).collect();
            let columns = format!(r#"[["k", "Int64"], ["x", "Int64"], ["s", "Utf8"], ["dept", "Utf8"], ["name", "Utf8"]{wide}]"#);
            crate::write::create_table(&lake, "t", &format!(r#"{{"columns": {columns}}}"#)).await?;
            let seq = crate::log::Sequencer::start(lake.clone(), None).await?;
            // (100 rows the filter hides come first, each with x = 5 and s = 'abc'; then the 20 it shows, x = k, s = k's digits)
            let rest: String = (5..16).map(|i| format!(", {i} AS c{i}")).collect();
            let hidden = |then: &str, shown: &str| format!("CASE WHEN value < 100 THEN {then} ELSE {shown} END");
            let fill = format!("SELECT value AS k, {} AS x, {} AS s, {} AS dept, 'n' || value AS name{rest} FROM range(120)", hidden("5", "value"), hidden("'abc'", "CAST(value AS VARCHAR)"), hidden("'hr'", "'eng'"));
            let files = crate::write::write_files(&lake, &lake.session(), "t", &fill, "fill", None).await?.expect("not yet recorded");
            crate::write::record(&lake, files, &seq).await?;
            // (a column renamed: the table is read through a view of its files (`named`), which works out the conditions
            // given its scan itself, on every row it reads)
            let Some(crate::write::Stmt::Ddl(renamed)) = crate::write::parse("ALTER TABLE t RENAME COLUMN c15 TO c_last") else { panic!("an ALTER TABLE") };
            for d in renamed {
                crate::ddl::apply(&lake, d, &crate::auth::Principal::node()).await?;
            }
            let grant = |columns: &[&str], rows: Option<&str>| {
                let g = Grant { privilege: "select".into(), on: On::Table("t".into()), columns: columns.iter().map(|c| c.to_string()).collect(), rows: rows.map(String::from) };
                Scope::granted(Arc::new(Access::granted(vec![g])))
            };
            let ann = grant(&[], Some("dept = 'eng'"));
            let lowered = grant(&[], Some("lower(dept) = 'eng'")); // (a filter that isn't leakproof: not offered to the files)
            let ks = |b: &[RecordBatch]| -> Vec<i64> { b.iter().flat_map(|b| b.column(0).as_any().downcast_ref::<datafusion::arrow::array::Int64Array>().unwrap().values().to_vec()).collect() };
            assert_eq!(ks(&answer(&lake, "SELECT k FROM t ORDER BY k", &ann).await?), (100..120).collect::<Vec<i64>>(), "its rows only");
            for scope in [&ann, &lowered] {
                for sql in ["SELECT * FROM t WHERE 100 / (x - 5) >= 0", "SELECT * FROM t WHERE k >= 0 AND 100 / (x - 5) >= 0", "SELECT * FROM t WHERE 100 / (x - 5) >= 0 ORDER BY k LIMIT 10"] {
                    for rows in [answer(&lake, sql, scope).await, pushed(&lake, sql, scope).await] {
                        assert!(rows.is_ok(), "{sql} is worked out on no hidden row: {rows:?}");
                        assert_eq!(count(&rows?), if sql.contains("LIMIT") { 10 } else { 20 }, "{sql}");
                    }
                }
                let limited = answer(&lake, "SELECT k FROM t LIMIT 10", scope).await?;
                assert_eq!(count(&limited), 10, "the limit is after the filter");
                assert!(ks(&limited).iter().all(|k| *k >= 100), "{limited:?}");
                for cast in [answer(&lake, "SELECT k FROM t WHERE s = 105", scope).await, pushed(&lake, "SELECT k FROM t WHERE s = 105", scope).await] {
                    assert!(cast.as_ref().is_ok_and(|b| ks(b) == [105]), "a cast of a hidden row's text is never worked out: {cast:?}");
                }
            }
            assert_eq!(text(&lake, "SELECT count(*) AS n, min(k) AS lo, max(k) AS hi FROM t", &ann).await?.lines().nth(3).unwrap().split_whitespace().collect::<Vec<_>>(), ["|", "20", "|", "100", "|", "119", "|"], "counted from its rows, never the files'");
            // (a reader granted `name` only, by a filter on `dept`: the filter reads `dept`, the reader may not)
            let named = grant(&["name"], Some("dept = 'eng'"));
            assert_eq!(count(&answer(&lake, "SELECT name FROM t", &named).await?), 20);
            let dept = answer(&lake, "SELECT dept FROM t", &named).await;
            assert!(dept.is_err_and(|e| format!("{e:#}").contains("permission denied")), "it still may not read dept");
            // (EXPLAIN ANALYZE: the filtered scan's rows and time, nothing of the files' rows, bytes or row groups)
            for sql in ["EXPLAIN ANALYZE SELECT k FROM t WHERE k >= 0", "EXPLAIN VERBOSE SELECT k FROM t WHERE k >= 0"] {
                let told = text(&lake, sql, &ann).await?;
                assert!(told.contains("GuardedExec: t, row filter of your grant"), "{sql}: {told}");
                for hidden in ["DataSourceExec", "rows=120", "(120)", "bytes_scanned", "row_groups", "dept = 'eng'"] {
                    assert!(!told.contains(hidden), "{sql} shows {hidden}: {told}");
                }
            }
            // (a condition that can fail on a row stays above the filtered scan; one that can't goes into it too)
            let physical = |sql: &str, scope: &Scope| {
                let (lake, sql, scope) = (lake.clone(), sql.to_string(), scope.clone());
                async move {
                    let ctx = session_for(&lake, &sql, "", None, &scope).await?;
                    let plan = crate::engine::sql(&ctx, &sql).await?.create_physical_plan().await?;
                    let shown = datafusion::physical_plan::displayable(plan.as_ref()).indent(false).to_string();
                    anyhow::Ok(shown)
                }
            };
            let above = physical("SELECT k FROM t WHERE 100 / (x - 5) >= 0", &ann).await?;
            assert!(above.contains("FilterExec") && above.contains("GuardedExec"), "{above}");
            // (a filter that no longer plans shows no row; one on no row's columns that is never true reads nothing)
            assert_eq!(count(&answer(&lake, "SELECT k FROM t", &grant(&[], Some("salary > 3"))).await?), 0);
            assert!(physical("SELECT k FROM t", &grant(&[], Some("1 = 0"))).await?.contains("EmptyExec"));
            assert_eq!(count(&answer(&lake, "SELECT k FROM t", &grant(&[], Some("1 = 1"))).await?), 120);
            // (a reader granted it with no filter, and the node: the files' scan, as before)
            for scope in [grant(&[], None), crate::auth::Principal::node().scope] {
                assert_eq!(count(&answer(&lake, "SELECT k FROM t", &scope).await?), 120);
                let plan = physical("SELECT k FROM t WHERE 100 / (x - 5) >= 0 OR k > 3", &scope).await?;
                assert!(!plan.contains("GuardedExec") && plan.contains("DataSourceExec"), "{plan}");
            }
            drop(seq);
            lake.cat.close().await?;
            let _ = std::fs::remove_dir_all(&dir);
            Ok(())
        }
        .await
    }

    use super::{exhausted, frugally, keep, peak_pool, retried, retrying, tails, task_with_peak, Facts, FactsMemo, Tail, Tails, TAILS};
    use datafusion::arrow::datatypes::{DataType, Field};
    use crate::store::TableMeta;
    use datafusion::common::DataFusionError;
    use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool};
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::prelude::SessionContext;
    use std::sync::Arc;

    /// A version's facts, told apart by their row count.
    fn facts(rows: usize) -> Arc<Facts> {
        let schema = Arc::new(datafusion::arrow::datatypes::Schema::empty());
        let mut count = datafusion::common::Statistics::new_unknown(&schema);
        count.num_rows = datafusion::common::stats::Precision::Exact(rows);
        Arc::new(Facts { schema, manifests: vec![], ranges: Default::default(), count, known: Default::default() })
    }

    fn rows(facts: Option<Arc<Facts>>) -> Option<usize> { facts?.count.num_rows.get_value().copied() }

    fn memo() -> FactsMemo { FactsMemo::default() }

    #[test]
    fn the_same_entry_hits_and_its_system_columns_version_is_its_own() {
        let mut memo = memo();
        let entry = Arc::new(TableMeta::default());
        assert!(memo.get(&entry, false).is_none(), "nothing kept yet");
        memo.put(&entry, false, &facts(1));
        assert_eq!(rows(memo.get(&entry, false)), Some(1), "the same Arc: the facts kept for it");
        memo.put(&entry, true, &facts(2));
        assert_eq!(rows(memo.get(&entry, true)), Some(2), "with system columns: facts of their own");
        assert_eq!(rows(memo.get(&entry, false)), Some(1), "and without them, still the first");
    }

    #[test]
    fn a_dropped_entry_misses_and_a_copy_made_by_unwrap_or_clone_misses() {
        let mut memo = memo();
        let entry = Arc::new(TableMeta::default());
        memo.put(&entry, false, &facts(3));
        let held = entry.clone();
        let copy = Arc::new(Arc::unwrap_or_clone(entry)); // (`held` still holds the entry, so this clones it)
        assert!(memo.get(&copy, false).is_none(), "a copy is another entry");
        assert_eq!(rows(memo.get(&held, false)), Some(3), "the entry itself still hits");
        drop(held);
        let next = Arc::new(TableMeta::default());
        assert!(memo.get(&next, false).is_none(), "an entry that is gone is never hit by another one");
    }

    #[test]
    fn dead_entries_leave_on_insert() {
        let mut memo = memo();
        let gone = Arc::new(TableMeta::default());
        memo.put(&gone, false, &facts(4));
        drop(gone);
        let next = Arc::new(TableMeta::default());
        memo.put(&next, false, &facts(5));
        assert_eq!(memo.by_key.len(), 1, "the dead entry left when the next one came in");
        assert_eq!(rows(memo.get(&next, false)), Some(5));
    }

    /// A version's facts with these manifests, and nothing else.
    fn sized(manifests: Vec<crate::manifest::Manifest>) -> Arc<Facts> {
        let schema = Arc::new(datafusion::arrow::datatypes::Schema::empty());
        let count = datafusion::common::Statistics::new_unknown(&schema);
        Arc::new(Facts { schema, manifests, ranges: Default::default(), count, known: Default::default() })
    }

    /// A manifest whose path is `path` bytes long (its size is what `facts_bytes` counts).
    fn manifest(path: usize) -> crate::manifest::Manifest {
        crate::manifest::Manifest { path: "m".repeat(path), files: 1, rows: 1, bytes: 1, ..Default::default() }
    }

    /// The planning facts memo holds at most `FACTS_BYTES` of manifests and `FACTS_ENTRIES` versions: a big table's
    /// manifests make room for what fits, and a version past the whole budget is not kept (so a lake of big tables
    /// can't hold memory for their manifest lists).
    #[test]
    fn the_facts_memo_is_bounded_by_bytes_as_well_as_entries() {
        use super::{FACTS_BYTES, FACTS_ENTRIES};
        let mut memo = memo();
        let (one, two, big) = (Arc::new(TableMeta::default()), Arc::new(TableMeta::default()), Arc::new(TableMeta::default()));
        let half = sized(vec![manifest(FACTS_BYTES / 2)]);
        let three_quarters = sized(vec![manifest(FACTS_BYTES / 2), manifest(FACTS_BYTES / 4)]);
        let past_the_budget = sized(vec![manifest(FACTS_BYTES), manifest(FACTS_BYTES)]);
        assert!(super::facts_bytes(&past_the_budget) > FACTS_BYTES);
        memo.put(&one, false, &half);
        assert!(memo.get(&one, false).is_some(), "a version that fits is kept");
        memo.put(&two, false, &three_quarters);
        assert!(memo.by_key.bytes() <= FACTS_BYTES, "two big versions don't both fit");
        assert!(memo.get(&one, false).is_none(), "the older one made room");
        assert!(memo.get(&two, false).is_some(), "the newer one is kept");
        memo.put(&big, false, &past_the_budget);
        assert!(memo.get(&big, false).is_none(), "past the whole budget: not kept");
        assert!(memo.get(&two, false).is_some(), "and it evicts nothing");
        assert!(memo.by_key.bytes() <= FACTS_BYTES);
        let metas: Vec<Arc<TableMeta>> = (0..FACTS_ENTRIES + 44).map(|_| Arc::new(TableMeta::default())).collect();
        for m in &metas {
            memo.put(m, false, &sized(vec![]));
        }
        assert_eq!(memo.by_key.len(), FACTS_ENTRIES, "the count bound holds");
        assert_eq!(memo.by_key.bytes(), 0, "and empty manifests count for nothing");
    }

    /// A statement's task has no tables of functions (its calls were bound as it was planned, `task_with_peak`), but one whose
    /// plan lists them (DataFusion's `information_schema.routines`, a streaming table) keeps them, and lists them.
    #[tokio::test]
    async fn a_task_keeps_the_functions_only_where_its_plan_lists_them() -> anyhow::Result<()> {
        use datafusion::arrow::array::AsArray;
        let ctx = SessionContext::new_with_config(datafusion::prelude::SessionConfig::new().with_information_schema(true));
        let (state, peak) = (ctx.state(), peak_pool(&ctx));
        for (sql, lists) in [("SELECT abs(-1) + sum(x) AS n FROM (VALUES (1), (2)) AS t(x)", false), ("SELECT count(*) AS n FROM information_schema.routines", true)] {
            let plan = state.create_physical_plan(&state.create_logical_plan(sql).await?).await?;
            let task = task_with_peak(&state, &peak, &plan)?;
            let kept = [task.scalar_functions().len(), task.aggregate_functions().len(), task.window_functions().len()];
            assert_eq!(kept, if lists { [state.scalar_functions().len(), state.aggregate_functions().len(), state.window_functions().len()] } else { [0; 3] }, "{sql}");
            let n = datafusion::physical_plan::collect(plan, task).await?[0].column(0).as_primitive::<datafusion::arrow::datatypes::Int64Type>().value(0);
            assert!(if lists { n > 100 } else { n == 4 }, "{sql}: {n}");
        }
        Ok(())
    }

    /// A statement's memory goes through `task_with_peak`'s pool, and its lake is busy on the line while it runs (11-06
    /// audit L9): with A's statement holding 80 of 100, B's spiller has B's half of the line, not the 20 A leaves; were A
    /// not marked busy, B's share would be the whole line.
    #[test]
    fn a_statement_through_its_peak_pool_marks_its_lake_busy() {
        let ledger = crate::ledger::Ledger::new(100, usize::MAX);
        let (a, b): (Arc<dyn MemoryPool>, Arc<dyn MemoryPool>) = (ledger.pool(), ledger.pool());
        let ctx = SessionContext::new_with_config_rt(datafusion::prelude::SessionConfig::new(), RuntimeEnvBuilder::new().with_memory_pool(a).build_arc().unwrap());
        let peak = peak_pool(&ctx);
        let empty: Arc<dyn datafusion::physical_plan::ExecutionPlan> = Arc::new(datafusion::physical_plan::empty::EmptyExec::new(Arc::new(datafusion::arrow::datatypes::Schema::empty())));
        let task = task_with_peak(&ctx.state(), &peak, &empty).unwrap();
        let sort = MemoryConsumer::new("a's sort").with_can_spill(true).register(task.memory_pool());
        sort.try_grow(80).unwrap();
        let b_sort = MemoryConsumer::new("b's sort").with_can_spill(true).register(&b);
        assert!(b_sort.try_grow(50).is_ok() && b_sort.try_grow(1).is_err(), "B's half");
        drop(sort);
        assert!(b_sort.try_grow(50).is_ok(), "A's statement over: B has the line");
    }

    #[test]
    fn only_memory_runs_out_is_retried_frugally() {
        // A window that ran out of memory (`held.rs`) is retried frugally.
        let window = DataFusionError::ResourcesExhausted("out of memory: a window holds more rows than this node's memory for queries (64 MB): partition it by more columns, or give the node more memory (--memory-gb)".into());
        assert!(exhausted(&anyhow::Error::new(window)));
        // DataFusion's spill-cap refusal (53100) carries the same words, and a frugal run would spill to the cap again.
        let cap = DataFusionError::ResourcesExhausted("The used disk space during the spilling process has exceeded the allowable limit of 10.00 MB. Please try increasing the config: `datafusion.runtime.max_temp_directory_size`.".into());
        assert!(!exhausted(&anyhow::Error::new(cap)));
        // The memory watch's stop (`oom::OOM`) says "out of memory", not "Resources exhausted": not retried either.
        assert!(!exhausted(&anyhow::anyhow!("{}", crate::oom::OOM)));
    }

    /// A retry after the watch stopped the first try answers the watch's stop, counted, whether the watch stops it again or
    /// the pool (half the room) refuses it (`retried`); a retry after the pool refused the first try answers what it ran into.
    #[test]
    fn a_retry_after_the_watchs_stop_answers_the_stop_whoever_ends_it() {
        let node = crate::node_state::NodeState::unhosted();
        let pool = || Err::<(), _>(anyhow::Error::new(DataFusionError::ResourcesExhausted("Failed to allocate additional 204.3 MB for FinalHashAggregateStream[3] with 0.0 B already allocated for this reservation - 170.7 MB remain available for the total memory pool".into())));
        let stops = || node.metrics.stopped_for_memory.load(std::sync::atomic::Ordering::Relaxed);
        let e = retried(&node, true, pool()).unwrap_err();
        assert_eq!((format!("{e:#}"), crate::codes::of(&e), stops()), (crate::oom::OOM.to_string(), "53200", 1), "the pool ended it: the watch's stop");
        let e = retried(&node, false, pool()).unwrap_err();
        assert!(format!("{e:#}").contains("Failed to allocate") && stops() == 1, "after the pool's refusal: the pool's again, not a stop");
        let e = retried(&node, true, Err::<(), _>(anyhow::anyhow!("division by zero"))).unwrap_err();
        assert!(format!("{e:#}") == "division by zero" && stops() == 1, "another error: as it is");
        assert!(retried(&node, true, Ok(())).is_ok() && stops() == 1, "an answer: as it is");
    }

    /// A query whose sort's merge the pool refused runs again frugally on one partition; one refused elsewhere, frugally on
    /// as many as it had. The words are DataFusion's as B50's sorts were refused.
    #[tokio::test]
    async fn a_sort_whose_merge_was_refused_runs_again_on_one_partition() {
        let refused = |what: &str| anyhow::Error::new(DataFusionError::ResourcesExhausted(format!("Failed to allocate additional 43.0 MB for {what} with 125.1 MB already allocated for this reservation - 15.6 MB remain available for the total memory pool: fair(pool_size: 682.7 MB)")));
        for (what, parts) in [("SortPreservingMergeExec[0]", 1), ("ExternalSorterMerge[1]", 1), ("HashJoinInput[2]", 4)] {
            let ctx = SessionContext::new_with_config(datafusion::prelude::SessionConfig::new().with_target_partitions(4));
            let tries = std::sync::Mutex::new(vec![]);
            let out = frugally(&crate::node_state::NodeState::unhosted(), &ctx, |c| {
                let (tries, refused) = (&tries, &refused);
                async move {
                    let mut tries = tries.lock().expect("the tries");
                    tries.push((c.state().config().target_partitions(), retrying()));
                    if tries.len() == 1 { Err(refused(what)) } else { Ok(()) }
                }
            }).await;
            assert!(out.is_ok(), "{what}: the retry answers");
            assert_eq!(*tries.lock().expect("the tries"), vec![(4, false), (parts, true)], "{what}");
            assert_eq!(ctx.state().config().target_partitions(), 4, "{what}: the first session is as it was");
        }
    }

    /// The form named `name` here: a read of one column of that name.
    fn form(name: &str) -> super::Form { (false, false, vec![Field::new(name, DataType::Int64, true)].into()) }

    /// A tail of form `name` at mark `of` through segment `through`, `bytes` long (the cache keeps only sizes here).
    fn tail(name: &str, of: u64, through: u64, bytes: usize) -> Arc<Tail> {
        Arc::new(Tail { of: (of, form(name)), through, bytes, ..Default::default() })
    }

    type Cache = Tails;

    fn cache() -> Cache { tails() }

    /// The tail kept for `table`'s `form`.
    fn found<'a>(c: &'a Cache, table: &str, name: &str) -> Option<&'a Arc<Tail>> { c.peek(table)?.iter().find(|t| t.of.1 == form(name)) }

    /// How many tails are kept, over every table and form.
    fn kept(c: &Cache) -> usize { c.iter().map(|(_, forms)| forms.len()).sum() }

    fn kept_bytes(c: &Cache) -> usize { c.iter().flat_map(|(_, forms)| forms).map(|t| t.bytes).sum() }

    #[test]
    fn two_forms_of_one_table_at_one_mark_are_both_kept() {
        let mut c = cache();
        keep(&mut c, "t", tail("keyed sys", 5, 9, 100));
        keep(&mut c, "t", tail("keyed", 5, 9, 40));
        assert_eq!(kept(&c), 2, "one tail per form");
        assert_eq!(found(&c, "t", "keyed sys").map(|t| t.bytes), Some(100), "found by its form");
        assert_eq!(found(&c, "t", "keyed").map(|t| t.bytes), Some(40), "found by its form");
        assert_eq!(c.bytes(), 140);
        assert_eq!(c.bytes(), kept_bytes(&c));
    }

    /// A read schema is one form however its fields print: a JSON column's field carries two metadata entries, and two
    /// copies of its map can print them in either order (12-19: a keyed table's upserts rebuilt its tail every other time).
    #[test]
    fn a_json_columns_tail_is_one_form_however_its_metadata_prints() {
        use datafusion::arrow::datatypes::Fields;
        let json = || -> Fields {
            let meta = std::collections::HashMap::from([("pg_type".to_string(), "json".to_string()), ("ARROW:extension:name".to_string(), "arrow.json".to_string())]);
            vec![Field::new("doc", DataType::Utf8View, true).with_metadata(meta)].into()
        };
        let a = json();
        // (each map hashes with keys of its own, so some copy prints its entries the other way round)
        let b = (0..64).map(|_| json()).find(|b| format!("{b:?}") != format!("{a:?}")).expect("a copy that prints otherwise");
        let mut c = cache();
        keep(&mut c, "t", Arc::new(Tail { of: (5, (true, true, a)), through: 9, bytes: 100, ..Default::default() }));
        keep(&mut c, "t", Arc::new(Tail { of: (5, (true, true, b.clone())), through: 9, bytes: 100, ..Default::default() }));
        assert_eq!(kept(&c), 1, "one form: the second read found the first's tail, and keeps none of its own");
        assert!(c.peek("t").unwrap()[0].of == (5, (true, true, b)), "found by the copy that prints otherwise");
    }

    #[test]
    fn a_newer_mark_for_one_form_drops_the_others_older_entry() {
        let mut c = cache();
        keep(&mut c, "t", tail("a", 5, 9, 100));
        keep(&mut c, "t", tail("b", 5, 9, 40));
        keep(&mut c, "u", tail("b", 1, 1, 8)); // (another table's tail is not dropped)
        keep(&mut c, "t", tail("a", 6, 7, 30));
        assert!(found(&c, "t", "b").is_none(), "b at mark 5 is older than a's new mark 6");
        assert!(found(&c, "u", "b").is_some(), "another table keeps its tail");
        assert_eq!(kept(&c), 2);
        assert_eq!(c.bytes(), 38, "the total is the kept entries' bytes");
        assert_eq!(c.bytes(), kept_bytes(&c));
    }

    #[test]
    fn an_older_mark_is_not_kept_for_a_form_with_no_entry() {
        let mut c = cache();
        keep(&mut c, "t", tail("a", 6, 7, 100));
        keep(&mut c, "t", tail("b", 5, 9, 40));
        assert!(found(&c, "t", "b").is_none(), "b at mark 5 is older than the table's mark 6");
        assert_eq!(kept(&c), 1);
        assert_eq!(c.bytes(), 100, "the total is a's bytes");
        assert_eq!(c.bytes(), kept_bytes(&c));
    }

    #[test]
    fn an_entry_at_an_older_mark_is_not_kept() {
        let mut c = cache();
        keep(&mut c, "t", tail("a", 5, 9, 100));
        keep(&mut c, "t", tail("a", 3, 9, 50)); // an older mark
        keep(&mut c, "t", tail("a", 5, 8, 60)); // the same mark, fewer segments
        let a = found(&c, "t", "a").expect("kept");
        assert_eq!((a.of.0, a.through, a.bytes), (5, 9, 100), "the newer entry stays");
        assert_eq!(c.bytes(), 100);
        keep(&mut c, "t", tail("a", 5, 12, 150)); // the same mark, more segments
        assert_eq!(found(&c, "t", "a").map(|t| t.through), Some(12), "a longer tail at the same mark replaces it");
        assert_eq!(c.bytes(), 150);
        assert_eq!(kept(&c), 1);
    }

    #[test]
    fn a_tail_past_the_whole_budget_is_not_kept_and_pushes_no_other_tail_out() {
        let mut c = cache();
        keep(&mut c, "u", tail("a", 1, 1, 10));
        keep(&mut c, "t", tail("a", 5, 9, 20));
        keep(&mut c, "t", tail("b", 5, 9, 30));
        keep(&mut c, "t", tail("a", 5, 12, TAILS + 1)); // (it replaces t's a, and alone is past the budget)
        assert!(found(&c, "u", "a").is_some(), "another table's tail stays");
        assert!(found(&c, "t", "b").is_some(), "the table's other form stays");
        assert!(found(&c, "t", "a").is_none(), "neither the tail past the budget nor the one it replaced is kept");
        assert_eq!(c.bytes(), 40);
        assert_eq!(c.bytes(), kept_bytes(&c));
        keep(&mut c, "v", tail("a", 1, 1, TAILS + 1)); // (a table with nothing kept keeps nothing)
        assert!(!c.contains("v") && c.bytes() == 40);
    }

    #[test]
    fn past_the_budget_the_tables_oldest_forms_go_then_the_least_recent_tables() {
        let mut c = cache();
        keep(&mut c, "u", tail("a", 1, 1, TAILS / 2));
        keep(&mut c, "t", tail("a", 5, 9, TAILS / 2));
        keep(&mut c, "t", tail("b", 5, 9, TAILS / 4)); // (over: u is the least recently used table)
        assert!(found(&c, "u", "a").is_none(), "the least recently used table goes");
        assert_eq!(kept(&c), 2, "t's two forms fit");
        keep(&mut c, "u", tail("a", 1, 1, TAILS / 8));
        keep(&mut c, "t", tail("c", 5, 9, TAILS / 2)); // (over alone: its oldest form goes, and no other table's tail)
        assert!(found(&c, "t", "a").is_none() && ["b", "c"].iter().all(|f| found(&c, "t", f).is_some()) && found(&c, "u", "a").is_some());
        assert_eq!(c.bytes(), TAILS / 8 * 7);
        assert_eq!(c.bytes(), kept_bytes(&c));
    }

    #[test]
    fn a_tails_batches_share_the_first_kept_batchs_schema() {
        use datafusion::arrow::array::{ArrayRef, Int64Array};
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::arrow::record_batch::RecordBatch;
        let fresh = || Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
        let batch = |schema: &Arc<Schema>, values: Vec<i64>| {
            let column: ArrayRef = Arc::new(Int64Array::from(values));
            RecordBatch::try_new(schema.clone(), vec![column]).unwrap()
        };
        // Two `Arc`s of one schema, as two segments' batches may carry them.
        let (first, second) = (fresh(), fresh());
        assert!(!Arc::ptr_eq(&first, &second));
        let mut t = Tail { of: (1, Default::default()), through: 0, ..Default::default() };
        t.add(vec![(1, vec![batch(&first, vec![1, 2])])], &first).unwrap();
        t.add(vec![(2, vec![batch(&second, vec![3])])], &fresh()).unwrap();
        assert_eq!(t.bounds.len(), t.rows.len());
        let kept = t.rows[0].schema();
        assert_eq!(t.rows.len(), 2);
        assert!(t.rows.iter().all(|b| Arc::ptr_eq(b.schema_ref(), &kept)), "every kept batch has the first kept batch's schema");
        assert_eq!(t.rows.iter().map(|b| b.num_rows()).sum::<usize>(), 3);
    }

    /// The first `v` of each batch `kept_by_bounds` keeps, of a tail as of `u`, under `filters` (`v` is column 0).
    fn kept_first_values(t: &Tail, u: u64, filters: &[datafusion::logical_expr::Expr], schema: &datafusion::arrow::datatypes::SchemaRef) -> Vec<i64> {
        use datafusion::arrow::array::AsArray;
        use datafusion::arrow::datatypes::Int64Type;
        let (rows, bounds) = t.upto_bounded(u);
        super::kept_by_bounds(rows, &bounds, filters, schema).iter().map(|b| b.column(0).as_primitive::<Int64Type>().value(0)).collect()
    }

    #[test]
    fn a_tails_batches_its_scans_filters_rule_out_are_skipped() {
        use datafusion::arrow::array::{ArrayRef, Int64Array, StringArray};
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::arrow::record_batch::RecordBatch;
        use datafusion::prelude::{col, lit};
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false), Field::new("s", DataType::Utf8, true), Field::new(crate::text::VERSION, DataType::Int64, true)]));
        // A two-row batch: `v` is `from` and `from + 1`, `s` is "a" and "b", and `_version` is `version` twice.
        let b = |from: i64, version: i64| {
            let columns: Vec<ArrayRef> = vec![Arc::new(Int64Array::from(vec![from, from + 1])), Arc::new(StringArray::from(vec!["a", "b"])), Arc::new(Int64Array::from(vec![version, version]))];
            RecordBatch::try_new(schema.clone(), columns).unwrap()
        };
        let mut t = Tail { of: (1, Default::default()), through: 0, ..Default::default() };
        t.add(vec![(1, vec![b(1, 5)]), (2, vec![b(3, 6)]), (3, vec![b(5, 7)])], &schema).unwrap();
        assert_eq!(t.bounds.len(), 3);
        assert!(t.bounds.iter().all(|slots| slots.iter().all(|slot| slot.get().is_none())), "nothing is worked out before a scan asks");
        let all = u64::MAX;
        assert_eq!(kept_first_values(&t, all, &[col("v").gt_eq(lit(5i64))], &schema), vec![5]);
        assert!(t.bounds.iter().all(|slots| slots[0].get().is_some() && slots[1].get().is_none() && slots[2].get().is_none()), "a scan works out only the columns its filters ask for");
        assert_eq!(kept_first_values(&t, all, &[col(crate::text::VERSION).gt(lit(5i64)).and(col(crate::text::VERSION).lt_eq(lit(6i64)))], &schema), vec![3]);
        assert_eq!(kept_first_values(&t, all, &[col("v").lt(lit(3i64)).or(col("v").gt(lit(4i64)))], &schema), vec![1, 5]);
        assert_eq!(kept_first_values(&t, all, &[col("v").gt(lit(100i64))], &schema), Vec::<i64>::new());
        assert_eq!(kept_first_values(&t, all, &[col("s").eq(lit("x"))], &schema), vec![1, 3, 5]);
        assert_eq!(kept_first_values(&t, all, &[], &schema), vec![1, 3, 5]);
    }

    #[test]
    fn a_tails_batch_cut_short_is_kept_and_leaves_its_batchs_bounds_alone() {
        use datafusion::arrow::array::{ArrayRef, Int64Array};
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::arrow::record_batch::RecordBatch;
        use datafusion::prelude::{col, lit};
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let v = |range: std::ops::Range<i64>| RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from_iter_values(range)) as ArrayRef]).unwrap();
        // Two small batches that fill `TAIL_BATCH` together: `add` re-cuts them at 8,192, so segment 1 ends inside the first.
        let mut t = Tail { of: (1, Default::default()), through: 0, ..Default::default() };
        t.add(vec![(1, vec![v(0..5000)]), (2, vec![v(5000..10000)])], &schema).unwrap();
        assert_eq!(t.rows.len(), 2);
        assert_eq!(t.bounds.len(), 2);
        let (rows, bounds) = t.upto_bounded(1);
        assert_eq!(rows.iter().map(|b| b.num_rows()).collect::<Vec<_>>(), vec![5000]);
        assert!(bounds[0].is_none(), "a batch cut short has no bounds of its own");
        assert_eq!(kept_first_values(&t, 1, &[col("v").gt_eq(lit(9000i64))], &schema), vec![0], "a batch cut short is kept");
        assert_eq!(kept_first_values(&t, u64::MAX, &[col("v").gt_eq(lit(5000i64))], &schema), vec![0, 8192], "the cut scan left the whole batch's bounds alone");
        assert_eq!(kept_first_values(&t, u64::MAX, &[col("v").gt_eq(lit(9000i64))], &schema), vec![8192]);
    }

    /// A query described and not run (Flight's GetFlightInfo, Postgres's Describe, a table made of it) has the types its rows
    /// have: a `round` whose places type coercion cast (TPC-DS q02, q78: decimal(34,16) described, decimal(33,2) run, before
    /// `FoldedCasts`), and a `sum` beside a `count(DISTINCT …)`, which DataFusion's rewrite sums twice (q16, q94, q95:
    /// decimal(17,2) and decimal(27,2), before `KeepTypes`). ADBC refuses a stream whose types differ from its announcement.
    #[tokio::test]
    async fn a_query_is_described_with_the_types_its_rows_have() {
        use datafusion::{execution::runtime_env::RuntimeEnv, prelude::SessionConfig};
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        ctx.sql("CREATE TABLE t AS SELECT * FROM (VALUES (1, CAST(1.50 AS DECIMAL(7,2))), (2, CAST(2.25 AS DECIMAL(7,2))), (2, CAST(3.00 AS DECIMAL(7,2)))) AS v(a, d)").await.unwrap().collect().await.unwrap();
        for sql in ["SELECT round(sum(d) / sum(d), 2) AS r FROM t", "SELECT count(DISTINCT a) AS n, sum(d) AS s FROM t", "SELECT a, count(DISTINCT d) AS n, sum(d) AS s, round(avg(d), 1) AS m FROM t GROUP BY a",
                    "SELECT round(sum(d) / sum(d), 2) AS r FROM t WHERE a > 9"] {
            let df = ctx.sql(sql).await.unwrap();
            let described: Vec<_> = super::described(&ctx, df.logical_plan()).unwrap().fields().iter().map(|f| f.data_type().clone()).collect();
            let rows = crate::engine::collect(df).await.unwrap();
            assert_eq!(described, rows[0].schema().fields().iter().map(|f| f.data_type().clone()).collect::<Vec<_>>(), "{sql}");
        }
    }
}

#[cfg(test)]
mod tail_pieces {
    //! A tail read by column, held in pieces (`Tail::hold`): what `within` and `cut` keep of it for a read of later segments.
    use super::{Span, Tail, PIECE};
    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::arrow::record_batch::RecordBatch;
    use std::sync::Arc;

    fn schema() -> SchemaRef { Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)])) }

    fn batch(rows: usize) -> RecordBatch { RecordBatch::try_new(schema(), vec![Arc::new(Int64Array::from_iter_values(0..rows as i64))]).unwrap() }

    /// `rows` rows of one column, as the piece of segments `first` to `last`.
    fn span(first: u64, last: u64, rows: usize) -> Span { Span { first, last, rows: crate::hot::Piece::of(&schema(), &[batch(rows)]).unwrap() } }

    fn tail(pieces: Vec<Span>, through: u64) -> Tail {
        let bytes = pieces.iter().map(|p| p.rows.bytes()).sum();
        Tail { of: (0, Default::default()), through, pieces, bytes, ..Default::default() }
    }

    /// Pieces of segments 1-2, 3-5 and 6-8, through 8.
    fn three() -> Tail { tail(vec![span(1, 2, 10), span(3, 5, 10), span(6, 8, 10)], 8) }

    fn lasts(t: &Tail) -> Vec<u64> { t.pieces.iter().map(|p| p.last).collect() }

    #[test]
    fn a_mark_inside_a_piece_keeps_none_of_it() {
        assert!(three().within(4, None).is_none(), "segments 3 to 5 are on both sides of mark 4");
    }

    #[test]
    fn a_mark_between_two_pieces_keeps_the_later_one() {
        let t = three().within(5, None).expect("the mark is between two pieces");
        assert_eq!((lasts(&t), t.through, t.of.0), (vec![8], 8, 5));
    }

    #[test]
    fn an_upto_between_two_pieces_keeps_the_earlier_one_through_its_last_segment() {
        let t = three().within(0, Some(4)).expect("the read stops between two pieces");
        assert_eq!((lasts(&t), t.through), (vec![2], 2));
    }

    #[test]
    fn cut_keeps_the_oldest_pieces_that_fit_and_none_when_none_fits() {
        let one = span(1, 2, 10).rows.bytes();
        let t = three().cut(2 * one).expect("two pieces fit");
        assert_eq!((lasts(&t), t.through), (vec![2, 5], 5));
        assert!(three().cut(0).is_none(), "no piece fits");
        let mut t = three();
        t.add(vec![(9, vec![batch(3)])], &schema()).unwrap();
        let t = t.cut(1 << 20).expect("all of it fits");
        assert_eq!((lasts(&t), t.rows.len(), t.ends.clone()), (vec![2, 5, 8], 1, vec![(9, 3)]), "the few rows after the pieces stay too");
    }

    #[test]
    fn another_forms_pieces_past_a_newer_mark_go_on() {
        let form = |name: &str| (false, false, vec![Field::new(name, DataType::Int64, false)].into());
        let mut kept = super::tails();
        super::keep(&mut kept, "t", Arc::new(Tail { of: (0, form("a")), ..three() }));
        super::keep(&mut kept, "t", Arc::new(Tail { of: (5, form("b")), ..tail(vec![], 9) }));
        let forms = kept.peek("t").unwrap();
        assert_eq!(forms.iter().map(|t| (t.of.0, t.through, lasts(t))).collect::<Vec<_>>(), vec![(5, 8, vec![8]), (5, 9, vec![])]);
        super::keep(&mut kept, "t", Arc::new(Tail { of: (7, form("b")), ..tail(vec![], 9) }));
        assert_eq!(kept.peek("t").unwrap().len(), 1, "a mark inside its last piece leaves the other form none");
    }

    /// A big append is several pieces of one segment, made at once, in its rows' order: a mark at the segment leaves none of
    /// them, and room for some keeps none, as a tail through a segment holds all its rows.
    #[tokio::test]
    async fn a_big_append_is_pieces_that_come_and_go_together() {
        let s = schema();
        let mut t = tail(vec![], 0);
        t.add(vec![(1, vec![batch(10)]), (2, vec![batch(2 * PIECE), batch(PIECE), batch(PIECE), batch(9)]), (3, vec![batch(PIECE)])], &s).unwrap();
        t.hold(&s, 4).await.unwrap();
        let of = |t: &Tail| t.pieces.iter().map(|p| (p.first, p.last, p.rows.rows())).collect::<Vec<_>>();
        assert_eq!(of(&t), vec![(1, 2, 2 * PIECE + 10), (1, 2, PIECE), (1, 2, PIECE + 9), (3, 3, PIECE)]);
        assert!(t.within(1, None).is_none(), "the first piece holds rows of both sides of mark 1");
        assert_eq!(t.within(2, None).map(|t| of(&t)), Some(vec![(3, 3, PIECE)]));
        assert_eq!(t.within(0, Some(1)).map(|t| (of(&t), t.through)), Some((vec![], 0)));
        let bytes = |n: usize| t.pieces[..n].iter().map(|p| p.rows.bytes()).sum::<usize>();
        assert_eq!(t.clone().cut(bytes(3)).map(|t| (of(&t).len(), t.through, t.bytes)), Some((3, 2, bytes(3))));
        assert!(t.clone().cut(bytes(2)).is_none(), "segment 2 whole or not at all, and segment 1 is in its first piece");
    }

    #[tokio::test]
    async fn a_tail_of_a_batch_or_more_is_held_in_pieces_cut_at_segments() {
        let s = schema();
        let mut t = tail(vec![], 0);
        t.add(vec![(1, vec![batch(5_000)]), (2, vec![batch(5_000)])], &s).unwrap();
        t.hold(&s, 4).await.unwrap();
        assert!(t.rows.is_empty() && t.ends.is_empty(), "the rows are pieces now");
        assert_eq!(t.pieces.iter().map(|p| (p.first, p.last, p.rows.rows())).collect::<Vec<_>>(), vec![(1, 2, 10_000)]);
        assert!(t.within(1, None).is_none(), "a fold of segment 1 stops inside the piece");
        assert_eq!(t.within(2, None).map(|t| t.pieces.len()), Some(0), "a fold of both keeps none");
    }
}
