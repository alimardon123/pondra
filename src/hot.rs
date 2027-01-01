//! Hot columns: the columns queries read lately, decoded, in memory. A scan takes a file's columns
//! from here when all it needs are here, and skips reading and decoding the Parquet file (TPC-H
//! runs about 1.5x faster hot). Files never change, so nothing here goes stale.
//!
//! Filled in the background, one file at a time, within `PONDRA_HOT_GB` (default: half of RAM, inside the
//! line it shares with the queries, which take its bytes back as they grow; 0 turns it off). The node's memory watch gives
//! the columns back past its trim line, before it stops any query (`oom.rs`). Only for a file a second scan came back to:
//! data read once — a backfill, a consumer reading the log through, a one-off report — passes through
//! without costing the CPU that decoding it would. A table whose columns are held keeps each file it
//! writes as written (`Keeping`), so its new files and a merge's are read from memory at once. When full,
//! the cache makes room only by dropping columns nobody read for a minute: a working set bigger than
//! memory is read from Parquet as before, instead of being churned through the cache. The loads a scan
//! starts wait for its query: the files the scan's plan reads carry a gate (`gated`), and the loads start
//! when the last copy of those files goes, with the query's plan, so no query pays for the loads it
//! starts, and a concurrent scan of the same file starts no second load (`busy`). A column of numbers takes the bytes each
//! batch's values need, not its type's (`narrow`), so the same memory holds two to sixteen times the rows.
//!
//! A lake held in memory (`memory://`) is different: its files are in memory already, so it loads a file on its
//! first read, not its second. Once the first query's loads have started and run, every file it holds
//! is hot; the first query itself reads Parquet, as before. A quarter of the query memory held the first
//! files a scan loaded and left the rest in Parquet for good (a 10M-row table of nine files kept five of
//! them hot at 0.33 GB of query memory).
//!
//! A Parquet file outside the lake may change under its name, so it is held under its version as listed and the store it is
//! read through (`outside`, ADR-226): another version is another key. It takes no room of a table's columns (`State::room`).
//!
//! A file with a lineage (another engine's, or written without a leader) gets its rows' system
//! columns from it here, and an append table's file with rows deleted is held without them: both
//! read as `query::files_once` reads them, cold or hot.
//!
//! Each column whose order can rule a batch out (integers, dates, times, decimals) keeps every
//! batch's least and greatest value, so a scan skips the 8,192-row batches its filters can't match,
//! as Parquet skips row groups: a query's own filters, and those its joins and top-N find as they
//! run (DataFusion's dynamic filters). Rows that arrive in time order make that most of a table
//! for a filter on the time; a top-N reads the batches in its key's order, so its bound is tight
//! after the first few, either way round.
use crate::file_formats::OpenFile;
use crate::store::{DataFile, Lake, Lineage, TableMeta};
use crate::kept_keys::{KeptKeys, Lookups};
use crate::left_out::LeftOut;
use crate::unread::{Cell, Unread};
use datafusion::datasource::listing::{ListingTable, ListingTableConfig};
use anyhow::{Context, Result};
use datafusion::arrow::array::{new_null_array, Array, ArrayData, ArrayRef, BooleanArray, Int64Array, RecordBatch, RecordBatchOptions, TimestampMicrosecondArray};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Schema, SchemaRef};
use datafusion::catalog::{Session, TableProvider};
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion::common::tree_node::{Transformed, TreeNodeRecursion};
use datafusion::common::{project_schema, stats::Precision, ColumnStatistics, ScalarValue, Statistics};
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfig, FileScanConfigBuilder};
use datafusion::datasource::source::{DataSource, DataSourceExec};
use datafusion::physical_expr::{DynamicFilterTracking, PhysicalExpr};
use datafusion::physical_optimizer::pruning::{PruningPredicate, PruningPredicateBuilder, PruningStatistics};
use datafusion::physical_plan::filter_pushdown::{FilterPushdownPropagation, PushedDown};
use datafusion::physical_plan::{empty::EmptyExec, execution_plan::replace_children_if_necessary, union::UnionExec, ExecutionPlan};
use datafusion::physical_plan::projection::{all_alias_free_columns, new_projections_for_columns};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex};
use crate::clock::Instant;
use std::time::Duration;

const IDLE: Duration = Duration::from_secs(60); // unread this long: may make room for others
const LATELY: Duration = Duration::from_secs(3600); // asked for within this: a new file keeps the column as a query's (`Hot::columns`)
const BATCH: usize = 8192;
/// The part of the budget (a sixteenth of the machine's memory) for what only the node's own work reads: a view kept
/// current reads its tables' files at every change, nobody waits for it, and at TPC-H's scale 100 its columns took 14 GB of
/// a node's memory to save it a few seconds a batch (ADR-101).
const OWN: usize = 8;
/// The most files `need` and `once` remember (paths): past it one is let go of, and is decoded again if read.
const NEED: usize = 1 << 16;

pub struct Hot {
    max: usize,
    own: bool,    // its budget is the user's (`PONDRA_HOT_GB`): kept beside the whole line (`ledger::Charged::inside`)
    memory: bool, // a lake held in memory (`memory://`): see the module's doc
    state: Mutex<State>,
    slots: Slots,
}

/// The turns loads take.
struct Slots {
    decode: tokio::sync::Semaphore, // one file at a time: loading competes with queries for CPU
    fetch: tokio::sync::Semaphore,  // and one from outside the lake, whose bytes may be long in coming: no table's load waits for them
}

impl Default for Slots {
    fn default() -> Slots { Slots { decode: tokio::sync::Semaphore::new(1), fetch: tokio::sync::Semaphore::new(1) } }
}

#[derive(Default)]
struct State {
    cols: HashMap<(String, String), Col>, // (file, column) -> its arrays, a batch each
    rows: BTreeMap<String, Arc<Vec<usize>>>, // file -> rows per batch (the same for all its columns)
    used: usize,
    own: usize,                      // of it, what only the node's own work reads (`Col::asked`), and `writing`'s part of the kind
    share: usize,                    // the most `own` may be (`OWN`)
    loading: usize,                  // what the decode running now holds, about: its footer's estimate (`load`)
    writing: usize,                  // what the files being written keep for here, all of them together (`Keeping`)
    busy: HashSet<String>,           // files being loaded
    once: std::collections::VecDeque<String>, // files a scan read once, oldest first (the next read loads them)
    read_once: HashSet<String>,      // the same, to look one up: a plan of 100,000 cold files looks each up (`twice`)
    noted: HashMap<String, Noted>,   // a kept view's query -> what its changes read (`Hot::note`)
    need: HashMap<String, usize>,    // files that didn't fit: the bytes they decode to, so no read decodes them again until that much is free
}

/// What the changes of a kept view read of the tables it joins: when they last did, and the columns by the table's folder, each
/// as a scan of its files reads it.
struct Noted {
    at: Instant,
    read: HashMap<String, Vec<FieldRef>>,
}

struct Col {
    column: Arc<Column>,
    read: Instant,
    asked: Option<Instant>, // when someone last waited for a query that read it (or it was loaded for one); None: only the node's own work read it (`Seen`)
}

impl Col {
    /// Its bytes in the share of what only the node's own work reads (`State::own`).
    fn own(&self) -> usize { if self.asked.is_none() { self.column.bytes() } else { 0 } }
}

/// A file's column as it is held: an array a batch, narrow where its numbers allow (`narrow`), which a scan reads as the
/// column's type (`batch`).
struct Column {
    of: DataType,
    arrays: Vec<ArrayRef>,
    from: Vec<crate::narrow::Base>, // (what each batch's values are from)
    ranges: Option<crate::scan::Bounds>,
    sizes: Sizes,
}

impl Column {
    /// The column of type `of` whose batches are `arrays`, all of that type.
    fn new(of: &DataType, arrays: Vec<ArrayRef>) -> Column {
        let ranges = crate::scan::bounds(&arrays);
        let (arrays, from) = crate::narrow::narrow(arrays, ranges.as_ref());
        let arrays = whole(arrays);
        let sizes = Sizes::of(&arrays, of);
        Column { of: of.clone(), arrays, from, ranges, sizes }
    }

    /// One that isn't held, and that no load asks for again: its file's reader makes it what the table has (`as_it_is`).
    fn unread() -> Column { Column::new(&DataType::Null, vec![]) }

    /// Its `i`-th batch, as it is held.
    fn cell(&self, i: usize) -> Cell { Cell { array: self.arrays[i].clone(), of: self.of.clone(), from: self.from[i] } }

    /// Its `i`-th batch's least and greatest value, whole numbers, where they are known.
    fn ends(&self, i: usize) -> Option<(i64, i64)> {
        let ends = self.ranges.as_ref()?;
        Some((crate::kept_keys::number(&ends[0], i)?, crate::kept_keys::number(&ends[1], i)?))
    }

    /// About its `i`-th batch's greatest value, or its least: its range's, or where it keeps none (floats and text) the greater
    /// of its first and its last row's, or the lesser, which it is where the rows came in the column's order or against it.
    /// (NULL: none known. None: a type a top-N's batches aren't put in order by.)
    fn about(&self, i: usize, greatest: bool) -> Option<ScalarValue> {
        if let Some(ranges) = &self.ranges {
            return ScalarValue::try_from_array(&ranges[usize::from(greatest)], i).ok();
        }
        if !self.of.is_floating() && !self.of.is_string() {
            return None;
        }
        let row = |r: usize| ScalarValue::try_from_array(&crate::narrow::wide(&self.arrays[i].slice(r, 1), &self.of, self.from[i]).ok()?, 0).ok();
        let ends = self.arrays[i].len().checked_sub(1).into_iter().flat_map(|last| [row(0), row(last)]).flatten().filter(|v| !v.is_null());
        ends.reduce(|a, b| if (b > a) == greatest { b } else { a }).or_else(|| ScalarValue::try_from(&self.of).ok())
    }

    /// Whether a batch of it is held narrow.
    fn narrow(&self) -> bool { self.from.iter().any(|b| !matches!(b, crate::narrow::Base::Itself)) }

    fn bytes(&self) -> usize { self.sizes.total() }
}

/// A held column's memory by batch, worked out once as it is held, so a statement's statistics (`statistics_of`) count
/// it without building each array's data again: its buffers, each once (`whole` keeps the one its batches share once: the
/// page of their strings), which of them each batch holds, what each batch held narrow takes more as a query reads it,
/// and each batch's nulls.
struct Sizes {
    bytes: Vec<usize>,    // each buffer's, by where its allocation starts
    holds: Vec<Vec<u32>>, // each batch's buffers, as indexes into `bytes`
    more: Vec<usize>,     // each batch's bytes once wide, past those held
    nulls: Vec<usize>,    // each batch's nulls
}

impl Sizes {
    fn of(arrays: &[ArrayRef], column: &DataType) -> Sizes {
        let width = |t: &DataType| t.primitive_width().unwrap_or(0);
        let (mut at, mut bytes) = (HashMap::new(), vec![]);
        let holds = arrays
            .iter()
            .map(|a| {
                let mut holds = vec![];
                buffers(&a.to_data(), &mut |b| {
                    let i = *at.entry(b.data_ptr().as_ptr() as usize).or_insert_with(|| {
                        bytes.push(b.capacity());
                        bytes.len() as u32 - 1
                    });
                    holds.push(i);
                });
                holds.sort_unstable();
                holds.dedup();
                holds
            })
            .collect();
        let more = arrays.iter().map(|a| a.len() * (width(column) - width(a.data_type()))).collect();
        let nulls = arrays.iter().map(|a| a.logical_nulls().map_or(0, |n| n.null_count())).collect();
        Sizes { bytes, holds, more, nulls }
    }

    fn total(&self) -> usize { self.bytes.iter().sum() }
}

/// Each of `d`'s buffers, its children's too.
fn buffers(d: &ArrayData, f: &mut dyn FnMut(&datafusion::arrow::buffer::Buffer)) {
    d.buffers().iter().for_each(&mut *f);
    if let Some(n) = d.nulls() {
        f(n.buffer());
    }
    d.child_data().iter().for_each(|c| buffers(c, f));
}

/// A file's hot columns as one scan takes them: each column's batches, each batch's rows, and the
/// ranges of the columns that have them. A batch is put together only when the scan reads it (`HotSource::open`),
/// so planning costs a few steps a file, not a step a batch.
#[derive(Clone)]
pub(crate) struct Held {
    columns: Vec<Arc<Column>>,
    pub(crate) rows: Arc<Vec<usize>>,
    ranges: Arc<HashMap<String, crate::scan::Bounds>>,
}

impl Held {
    /// A file with no columns held: its rows in batches of `BATCH`, the last one shorter. A scan of no columns reads
    /// these, and no data.
    fn rows_only(rows: u64) -> Held {
        let rows = rows as usize;
        let batches: Vec<usize> = (0..rows).step_by(BATCH).map(|at| BATCH.min(rows - at)).collect();
        Held { columns: vec![], rows: Arc::new(batches), ranges: Default::default() }
    }

    /// The i-th batch of the columns `projection` names (indexes into `columns`), as they are held.
    pub(crate) fn batch(&self, projection: &[usize], i: usize) -> Unread { Unread::of(projection.iter().map(|&c| self.columns[c].cell(i)).collect(), self.rows[i]) }

    /// The same, without the rows left out by their key (`left_out`), some columns of the file's each. `later`: those whose key is
    /// found by a hash are there yet, and what they are to be left out by.
    fn rest(&self, projection: &[usize], i: usize, out: &[Leaves], later: bool) -> datafusion::error::Result<Unread> {
        let mut b = self.batch(projection, i);
        b.cells.extend(out.iter().flat_map(|(key, _)| key.iter()).map(|&c| self.columns[c].cell(i)));
        let (mut at, mut hashed) = (projection.len(), vec![]);
        for (key, out) in out {
            let own = at..at + key.len();
            at = own.end;
            if later && out.by_hash() {
                hashed.push((own, out));
                continue;
            }
            let ends = if let [c] = key[..] { self.columns[c].ends(i) } else { None };
            let stay = out.scanned(&mut b.cells[own], ends)?;
            b = b.kept(stay, None)?;
        }
        b.later = hashed.into_iter().map(|(own, out)| (b.cells[own].to_vec(), out.clone())).collect();
        b.cells.truncate(projection.len());
        Ok(b)
    }

    /// Each of its columns' least and greatest value in each of its batches, where they are known.
    pub(crate) fn ends(&self) -> Vec<Option<crate::scan::Bounds>> { self.columns.iter().map(|c| c.ranges.clone()).collect() }

    /// Held columns `columns` (one per field of `fields`, in its order), with each one's ranges by its field's name.
    fn new(fields: &[FieldRef], rows: Arc<Vec<usize>>, columns: Vec<Arc<Column>>) -> Held {
        let ranges = fields.iter().zip(&columns).filter_map(|(f, c)| Some((f.name().clone(), c.ranges.clone()?))).collect();
        Held { columns, rows, ranges: Arc::new(ranges) }
    }
}

/// Rows of a table's log read by column (`query::Tail`), held as a file's are: narrow, in batches of `BATCH`, with each
/// column's least and greatest value, which the planner asks for.
#[derive(Clone)]
pub struct Piece {
    held: Held,
    schema: SchemaRef,
    ends: Arc<HashMap<String, (ScalarValue, ScalarValue)>>, // each measured column's least and greatest value (`ends_of`)
}

impl Piece {
    /// The rows of `rows` (all of `schema`'s columns, in its order) held as a file's are. None is an error: a piece is
    /// never empty of what it was made of.
    pub fn of(schema: &SchemaRef, rows: &[RecordBatch]) -> Result<Piece> {
        let fields = schema.fields();
        if fields.is_empty() {
            let total: usize = rows.iter().map(|b| b.num_rows()).sum();
            return Ok(Piece { held: Held::rows_only(total as u64), schema: schema.clone(), ends: Default::default() });
        }
        let columns: Vec<Vec<ArrayRef>> = (0..fields.len()).map(|c| rows.iter().map(|b| b.column(c).clone()).collect()).collect();
        let (lens, columns) = made(fields.iter().zip(columns)).context("a log's rows, held by column, cut into batches")?;
        let ends = ends_of(fields, &columns);
        let held = Held::new(fields, Arc::new(lens), columns.into_iter().map(Arc::new).collect());
        Ok(Piece { held, schema: schema.clone(), ends: Arc::new(ends) })
    }

    /// Its rows (a test's: `query::kept_forms`).
    #[cfg(test)]
    pub fn rows(&self) -> usize { self.held.rows.iter().sum() }

    /// Its columns' memory (`Column::bytes`).
    pub fn bytes(&self) -> usize { self.held.columns.iter().map(|c| c.bytes()).sum() }

    /// Its columns `schema` names, in its order (the same arrays, not copies), with its rows as they are. A scan of no
    /// columns reads its rows alone.
    fn read(&self, schema: &SchemaRef) -> Result<Held> {
        let mut columns = Vec::with_capacity(schema.fields().len());
        for f in schema.fields() {
            let i = self.schema.index_of(f.name())?;
            anyhow::ensure!(self.schema.field(i).data_type() == f.data_type(), "a log's column {} is read as another type", f.name());
            columns.push(self.held.columns[i].clone());
        }
        Ok(Held::new(schema.fields(), self.held.rows.clone(), columns))
    }
}

/// Each measured column's least and greatest value over `columns`' batches, from their own ranges: a column that is NULL
/// throughout has none, and a batch of NULLs adds nothing.
fn ends_of(fields: &[FieldRef], columns: &[Column]) -> HashMap<String, (ScalarValue, ScalarValue)> {
    fields
        .iter()
        .zip(columns)
        .filter(|(f, _)| measured(f.data_type()))
        .filter_map(|(f, c)| {
            let r = c.ranges.as_ref()?;
            let (mut lo, mut hi) = (None::<ScalarValue>, None::<ScalarValue>);
            for k in 0..r[0].len() {
                let (least, most) = (ScalarValue::try_from_array(&r[0], k).ok()?, ScalarValue::try_from_array(&r[1], k).ok()?);
                if least.is_null() || most.is_null() {
                    continue;
                }
                lo = Some(match lo { Some(x) if x <= least => x, _ => least });
                hi = Some(match hi { Some(x) if x >= most => x, _ => most });
            }
            Some((f.name().clone(), (lo?, hi?)))
        })
        .collect()
}

/// The planner's ranges of a table's files (`known`) widened by its log pieces (`Piece`): a column's range is the union of
/// the files' and the pieces'. With files but no range known of them, none (nothing is claimed); without files, the pieces'
/// own. `distinct` stays as it was. `log_rows.rs` says why the ranges matter.
pub fn widened(known: &Arc<HashMap<String, Known>>, log: &[Piece], files: bool) -> Arc<HashMap<String, Known>> {
    if log.is_empty() {
        return known.clone();
    }
    let union = |a: (ScalarValue, ScalarValue), b: &(ScalarValue, ScalarValue)| (if a.0 <= b.0 { a.0 } else { b.0.clone() }, if a.1 >= b.1 { a.1 } else { b.1.clone() });
    let names: std::collections::BTreeSet<&String> = known.keys().chain(log.iter().flat_map(|p| p.ends.keys())).collect();
    let out = names
        .into_iter()
        .map(|name| {
            let pieces = log.iter().filter_map(|p| p.ends.get(name));
            let range = match files {
                true => known.get(name).and_then(|k| k.range.clone()).and_then(|r| pieces.fold(Some(r), |acc, e| Some(union(acc?, e)))),
                false => pieces.fold(None, |acc: Option<(ScalarValue, ScalarValue)>, e| Some(acc.map_or_else(|| e.clone(), |a| union(a, e)))),
            };
            (name.clone(), Known { range, distinct: known.get(name).and_then(|k| k.distinct) })
        })
        .collect();
    Arc::new(out)
}

/// The decoded columns give memory back first when the node needs it (`Lake::caches`): a column is decoded again when it is read.
/// A lake's hot columns, made as it opens (`lake_state::Registered::add_at_open`), sized by what it says of itself: its
/// caches give memory back in the order it lists them, these first (`Lake::caches`), and its merges' old files go from it
/// (`files_gone`).
impl crate::lake_state::LakeState for Hot {
    const NAME: &'static str = "hot";
    const ABOUT: &'static str = "decoded columns of the files queries read lately";

    fn make() -> Self { Hot::new(false, None, crate::store::memory_limit()) } // (a lake that didn't open: the process's query memory's quarter, as a page's)

    fn make_as_it_opens(opening: &crate::lake_state::Opening) -> Self { Hot::new(opening.memory, opening.ram, opening.queries) }

    fn cache(self: Arc<Self>) -> Option<Arc<dyn crate::ledger::Charged>> { Some(self) }

    fn keeps_files(&self) -> bool { self.on() }

    fn files_gone(&self, files: &[(String, u64)]) { self.forget(files) }
}

/// A lake's hot columns (`Hot`).
pub fn of(lake: &Lake) -> Arc<Hot> { lake.state::<Hot>().expect("the engine keeps a lake's hot columns (`engine::ENGINE`)") }

impl crate::ledger::Charged for Hot {
    fn held(&self) -> usize { self.usage().0 }

    fn give_back(&self, bytes: usize) -> usize { self.trim(bytes) }

    fn gives_back(&self) -> bool { true }

    fn inside(&self) -> bool { !self.own }
}

impl Hot {
    /// The cache of a lake: `memory` for a lake held in memory. Its budget is half of the machine's memory, inside the line
    /// it shares with the queries, which take its bytes back as they grow (`room_for`, `ledger::Ledger`); see the module's doc.
    /// (A page, whose machine's memory isn't read, keeps its node's query memory's, `queries`: all of it for a lake held in
    /// memory.) `ram` is the memory of its node's machine (`Machine::ram`).
    pub fn new(memory: bool, ram: Option<usize>, queries: usize) -> Hot {
        let gb = crate::env::parse::<f64>("PONDRA_HOT_GB");
        let max = gb.map(|g| (g * (1u64 << 30) as f64) as usize).unwrap_or_else(|| match (ram, memory) {
            (Some(ram), _) => ram / 2,
            (None, true) => queries,
            (None, false) => queries / 4,
        });
        Hot { max, own: gb.is_some(), memory, state: Mutex::new(State { share: max / OWN, ..Default::default() }), slots: Slots::default() }
    }

    pub fn on(&self) -> bool { self.max > 0 }
    /// Might a table of `bytes` in its files be held whole? (They decode to more: false says it isn't.)
    pub(crate) fn may_hold(&self, bytes: u64) -> bool { bytes < self.max as u64 }

    /// Bytes held (with the estimate of a decode running now, and what the files being written keep), the most it may hold, and files being loaded (or waiting to be).
    pub fn usage(&self) -> (usize, usize, usize) {
        let s = self.state.lock().unwrap();
        (s.used + s.loading + s.writing, self.max, s.busy.len())
    }

    /// Drop the least recently read columns until `bytes` are freed, and say how many were (the one
    /// watch, `oom::start`, asks for it when the node's memory passes its trim line, and a query's grow
    /// past the whole line, `ledger::Ledger`). A column a query holds stays (`held_elsewhere`).
    pub(crate) fn trim(&self, bytes: usize) -> usize {
        // (never waiting on a reader: a scan holding the lock gives back nothing now, and the columns go once it's let go)
        let mut s = match self.state.try_lock() {
            Ok(s) => s,
            Err(std::sync::TryLockError::WouldBlock) => return 0,
            Err(std::sync::TryLockError::Poisoned(p)) => p.into_inner(),
        };
        let mut oldest: Vec<_> = s.cols.iter().map(|(k, c)| (!outer(&k.0), c.read, k.clone())).collect(); // (those of files outside the lake first)
        oldest.sort();
        let (mut freed, mut gone) = (0, vec![]);
        for (_, _, k) in oldest {
            if freed >= bytes {
                break;
            }
            // (letting go of a column a running scan holds frees nothing, and a grow admitted on its bytes passed the line
            // while the next read decoded it again: it stays, and isn't counted; 11-07 audit M3)
            if s.cols.get(&k).is_some_and(|c| held_elsewhere(&c.column)) {
                continue;
            }
            if let Some(c) = s.let_go(&k) {
                freed += c.column.bytes();
                gone.push(c);
            }
        }
        drop(s);
        drop(gone); // (the columns' memory is let go of after the lock)
        freed
    }

    /// Let go of the files a table's commit replaced (`TableMeta::garbage`): no query plans them
    /// again, and one that already has holds its own batches. Kept until the budget needed room, a
    /// busy table's merges filled it with files nobody could read (a soak's nodes held 537 MB of
    /// columns after 25 minutes, of a table of a few tens).
    pub fn forget(&self, replaced: &[(String, u64)]) {
        if !self.on() || replaced.is_empty() {
            return;
        }
        let mut s = self.state.lock().unwrap();
        if !s.need.is_empty() {
            // (a file that didn't fit was never held, so it is let go of here whether or not any file was)
            let replaced: HashSet<&str> = replaced.iter().map(|(p, _)| p.as_str()).collect();
            s.need.retain(|k, _| !replaced.contains(base(k)));
        }
        // (held as its path, or as `path#…` without its deleted rows: `key`)
        let gone: HashSet<&str> = replaced.iter().map(|(p, _)| p.as_str()).filter(|p| held(&s.rows, p)).collect();
        if gone.is_empty() {
            return; // (most commits: what they replaced went at an earlier one)
        }
        let State { cols, rows, used, own, .. } = &mut *s;
        cols.retain(|(k, _), c| {
            let stays = !gone.contains(base(k));
            if !stays {
                (*used, *own) = (*used - c.column.bytes(), *own - c.own());
            }
            stays
        });
        rows.retain(|k, _| !gone.contains(base(k)));
    }

    /// Lets go of what is held of `f`, a file outside the lake, as it was before it changed: no statement lists it so again.
    fn changed(&self, f: &DataFile) {
        let Some(version) = &f.version else { return };
        let (now, of) = (outside_key(f, version), outside_key(f, &crate::data_file::Version { e_tag: String::new(), store: version.store.clone() }));
        let mut s = self.state.lock().unwrap();
        let before: HashSet<String> = s.rows.range(of.clone()..).map(|(k, _)| k).take_while(|k| k.starts_with(&of)).filter(|k| !k.starts_with(&now)).cloned().collect();
        if !before.is_empty() {
            let gone: Vec<(String, String)> = s.cols.keys().filter(|(k, _)| before.contains(k)).cloned().collect();
            gone.iter().for_each(|k| _ = s.let_go(k));
        }
    }

    /// `file`'s columns of `schema` as they are held, if all of them are (`get`), marked as read by a query's scan, so the
    /// cache keeps them as a query's. Nothing is loaded here: a column that isn't held is None, and the plan loads it.
    pub(crate) fn whole(&self, f: &DataFile, schema: &SchemaRef) -> Option<Held> { self.get(&f.path, schema, true) }

    /// `file`'s columns of `schema`, if all of them are here, as a `Held`. None when a column's arrays aren't of the
    /// field's type, or a field that can't be null holds one: the checks a batch's build made, made once here (all of
    /// a column's arrays share its type).
    /// `waited`: someone waits for the query that reads them (`Seen`).
    fn get(&self, file: &str, schema: &SchemaRef, waited: bool) -> Option<Held> {
        let mut guard = self.state.lock().unwrap();
        let s = &mut *guard;
        let rows = s.rows.get(file)?.clone();
        let now = Instant::now();
        let mut columns = vec![];
        for f in schema.fields() {
            let c = s.cols.get_mut(&(file.to_string(), f.name().clone()))?;
            if c.column.arrays.len() != rows.len() || c.column.of != *f.data_type() || (!f.is_nullable() && c.column.arrays.iter().any(|a| a.null_count() > 0)) {
                return None;
            }
            c.read = now;
            if waited {
                s.own -= c.own();
                c.asked = Some(now);
            }
            columns.push(c.column.clone());
        }
        Some(Held::new(schema.fields(), rows, columns))
    }

    /// Decode `file`'s columns among `fields` that aren't here yet, in the background, if they
    /// can fit in `room` (`room_for`, read once a scan: it reads the process's memory from the OS) (`deletes`: without its
    /// deleted rows). The decode waits for `gate` to open: the scan's query is over then (`gated`). Returns whether a load
    /// was started. Of a scan nobody waits for (`waited`), within the share of such (`OWN`).
    #[allow(clippy::too_many_arguments)]
    fn load(self: &Arc<Self>, lake: Arc<Lake>, file: DataFile, fields: Vec<FieldRef>, deletes: bool, gate: LoadGate, cut: Option<Vec<(u64, u64)>>, room: usize, waited: bool) -> bool {
        let read = cut.as_ref().map_or(file.bytes, |c| c.iter().map(|(from, to)| to - from).sum());
        let outside = file.version.is_some();
        // (decoded ZSTD Parquet: roughly 4x, LZ4's 3x, checked after. A file outside the lake may be far bigger than one of ours, and have
        // a thousand columns: its footer says what those asked take, as its load reads it)
        let guess = if outside { 0 } else { (read as usize).max(1 << 20) * 4 };
        let key = cut.as_deref().map_or_else(|| key(&file, deletes), |c| cut_key(&file, c));
        let memory = self.memory && !outside; // (a file outside the lake isn't in its memory)
        let fields: Vec<FieldRef> = {
            let mut s = self.state.lock().unwrap();
            let missing: Vec<FieldRef> = fields.into_iter().filter(|f| !s.cols.contains_key(&(key.clone(), f.name().clone()))).collect();
            if missing.is_empty() || s.busy.contains(&key) || !s.tries(&key, guess, memory, room, waited) {
                return false;
            }
            s.busy.insert(key.clone());
            missing
        };
        let hot = self.clone();
        let node = lake.node.clone();
        node.tasks.spawn_node(crate::spawns::Vital::Stop, async move {
            let _ = gate.await; // (the scan's query is over: its plan was dropped)
            let _turn = if outside { &hot.slots.fetch } else { &hot.slots.decode }.acquire().await;
            // (the room now, not when the scan asked: its query is over, and the next may hold what it left)
            let room = hot.room_for(&lake);
            // The decode holds its estimate on the line while it runs (11-07 audit L6): what it reads and keeps is in no
            // cache yet, and a query's grow meanwhile goes by what the caches hold (`ledger::Ledger::cached`).
            let line = lake.ledger().filter(|_| !hot.own).cloned();
            let held = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let fits = {
                let (hot, line, held) = (hot.clone(), line.clone(), held.clone());
                move |estimate: usize| {
                    let mut s = hot.state.lock().unwrap();
                    let fits = s.room(outside, estimate, if waited { 0 } else { estimate }, room);
                    if fits {
                        s.loading += estimate;
                        held.store(estimate, std::sync::atomic::Ordering::Relaxed);
                        if let Some(line) = &line {
                            line.cache_grew(estimate);
                        }
                    }
                    fits
                }
            };
            // (a file from outside the lake may be made to break its reader: that is this load's end, not the node's)
            let decoded = crate::spawns::erring(async {
                let Some(version) = &file.version else { return decode(&lake, &file, &fields, deletes, fits, cut).await };
                let room = |n: usize| hot.state.lock().unwrap().room(true, n, if waited { 0 } else { n }, room);
                let open = match fetched(&lake, &file, version, &fields, cut, room).await? {
                    Ok(open) => open,
                    Err(takes) => return Ok(Err(takes)),
                };
                let (_slot, fields) = (hot.slots.decode.acquire().await, fields.clone());
                let read = tokio::task::spawn_blocking(move || read_opened(open.as_ref(), &[], &fields, None, fits, true)).await;
                Ok(read.ok().and_then(Result::ok).unwrap_or(Err(usize::MAX))) // (not one to decode: this version of it isn't read for it again)
            }).await;
            let estimate = held.load(std::sync::atomic::Ordering::Relaxed);
            hot.state.lock().unwrap().loading -= estimate; // (let go of before the room is read, as `room_for` reads it)
            if let Some(line) = &line {
                line.cache_shrank(estimate);
            }
            let room = hot.room_for(&lake);
            let mut s = hot.state.lock().unwrap();
            s.busy.remove(&key);
            let (rows, columns) = match decoded {
                Ok(Ok(decoded)) => decoded,
                Ok(Err(estimate)) => return s.needs(key.clone(), estimate), // (its footer says it can't fit: not decoded)
                Err(_) => return,
            };
            if s.rows.get(&key).is_some_and(|r| **r != rows) {
                return; // (batches cut differently: can't be combined)
            }
            let bytes: usize = columns.iter().map(Column::bytes).sum();
            if !s.room(outside, bytes, if waited { 0 } else { bytes }, room) {
                s.needs(key.clone(), bytes); // (the next scan waits for this much room before it decodes the file again)
                return;
            }
            s.need.remove(&key);
            s.hold(&key, fields.iter().map(|f| (f, waited.then(Instant::now))), rows, columns);
            drop(s);
            if let Some(line) = &line {
                line.cache_grew(bytes); // (the columns are the cache's now, until the watch's next look counts them)
            }
            crate::oom::wake(); // (the columns are in: the watch may need to give some back)
        });
        true
    }

    /// The most the cache may hold now: its budget; and past the node's trim line (`oom::trim_line`), no more
    /// than the room the node has under it. So the cache loads only while the node is under the line, rather
    /// than loading what the watch would trim and decoding it again. Its budget is beside the query memory where
    /// the watch runs, which gives the columns back before it stops a query; where none runs (`pondra sql`, a
    /// page), nothing would give them back, so they take only what queries don't reserve, as they did everywhere.
    /// Within the whole line too, where the queries and the caches fit together (`ledger::Ledger`, all of
    /// `PONDRA_MEMORY_GB` when it is set): no more than what the queries' reservations and the other caches leave,
    /// unless `PONDRA_HOT_GB` gives the columns a budget of their own.
    /// Called outside the state's lock (it takes the lock itself).
    pub fn room_for(&self, lake: &Lake) -> usize {
        let room = match crate::oom::watching() {
            true => self.max,
            false => {
                let (reserved, limit) = lake.memory();
                self.max.min(limit.saturating_sub(reserved))
            }
        };
        let held = self.usage().0;
        let room = match lake.ledger() {
            // (what the caches held at the watch's last look counts these columns too)
            Some(l) if !self.own => room.min(l.whole().saturating_sub(l.reserved().saturating_add(l.cached().saturating_sub(held)))),
            _ => room,
        };
        match crate::oom::trim_line() {
            Some(trim) => room.min(held + trim.saturating_sub(lake.node.machine.resident().unwrap_or(0))),
            None => room,
        }
    }

    /// Whether what the changes of a kept view with the query `sql` read is noted here (`note`), which it is again then. (True with
    /// no hot columns: there is nothing to note.)
    pub fn noted(&self, sql: &str) -> bool {
        !self.on() || self.state.lock().unwrap().noted.get_mut(sql).filter(|n| n.at.elapsed() < LATELY).map(|n| n.at = Instant::now()).is_some()
    }

    /// Notes what those changes read (`Noted`): a file of those tables written from now on keeps these columns, read before or
    /// not. A load of one table after another left the last ones' files unread until the first change of another table, and
    /// that one and the four after it read them as Parquet: 0.5 s each over 30 million line items, 0.12 s once held.
    pub fn note(&self, sql: &str, read: HashMap<String, Vec<FieldRef>>) {
        let mut s = self.state.lock().unwrap();
        s.noted.retain(|_, n| n.at.elapsed() < LATELY);
        s.noted.insert(sql.to_string(), Noted { at: Instant::now(), read });
    }

    /// What a new file of the table whose files are under `folder` keeps of its rows, like `schema`'s, as it is written
    /// (`tier::Encoding`): the columns the table is held with, and those a kept view's changes read (`columns`). None when there
    /// are none, or the rows lack one of them: `load` reads the file later.
    pub fn keeping(self: &Arc<Self>, lake: &Lake, folder: &str, schema: &Schema) -> Option<Keeping> {
        let columns: Vec<Kept> = self.columns(folder, schema).into_iter().map(|(of, asked)| Some(Kept { at: schema.index_of(of.name()).ok()?, of, asked, arrays: vec![], bytes: 0 })).collect::<Option<_>>()?;
        let line = lake.ledger().filter(|_| !self.own).cloned();
        (!columns.is_empty()).then(|| Keeping { hot: self.clone(), line, room: self.room_for(lake), columns })
    }

    #[cfg(test)]
    pub(crate) fn has(&self, path: &str) -> bool { held(&self.state.lock().unwrap().rows, path) }

    /// The columns held of files outside the lake, each with its file's key.
    #[cfg(test)]
    pub(crate) fn outside_held(&self) -> Vec<(String, String)> { self.state.lock().unwrap().cols.keys().filter(|(f, _)| outer(f)).cloned().collect() }

    /// The columns held of the file at `path`, by name.
    #[cfg(test)]
    pub(crate) fn names(&self, path: &str) -> std::collections::BTreeSet<String> {
        self.state.lock().unwrap().cols.keys().filter(|(f, _)| f == path).map(|(_, c)| c.clone()).collect()
    }

    /// `column` of the file at `path`, held as a read would leave it.
    #[cfg(test)]
    pub(crate) fn held(&self, path: &str, column: &str, arrays: Vec<ArrayRef>) {
        let field = Arc::new(Field::new(column, arrays[0].data_type().clone(), true));
        assert!(self.put(path, &[field], vec![arrays], self.max) > 0);
    }

    /// The columns of `schema` (by name) that the table's files under `folder` are held with here,
    /// each with the type it is held as and when it was last asked for, if lately (`Col::asked`, `LATELY`); and those that a kept
    /// view's changes read (`note`), asked for by nobody. Empty when hot is off or there are none.
    fn columns(&self, folder: &str, schema: &Schema) -> Vec<(FieldRef, Option<Instant>)> {
        if !self.on() {
            return vec![];
        }
        let s = self.state.lock().unwrap();
        let prefix = format!("data/{folder}/"); // (the slash: table `t` doesn't take `t2`'s files)
        let files: Vec<&String> = s.rows.range(prefix.clone()..).take_while(|(k, _)| k.starts_with(&prefix)).map(|(k, _)| k).collect();
        let noted: Vec<&FieldRef> = s.noted.values().filter(|n| n.at.elapsed() < LATELY).filter_map(|n| n.read.get(folder)).flatten().collect();
        schema
            .fields()
            .iter()
            .filter_map(|f| {
                let mut held = files.iter().filter_map(|file| s.cols.get(&(file.to_string(), f.name().clone()))).peekable();
                let Some(of) = held.peek().map(|c| c.column.of.clone()) else {
                    return noted.iter().find(|n| n.name() == f.name()).map(|n| ((*n).clone(), None));
                };
                Some((Arc::new(Field::new(f.name(), of, true)), held.filter_map(|c| c.asked).max().filter(|at| at.elapsed() < LATELY)))
            })
            .collect()
    }

    /// Holds the columns a write kept of the file at `path`, as `decode` would have them (`made`): how many bytes, or none.
    #[cfg(test)]
    fn put(&self, path: &str, fields: &[FieldRef], columns: Vec<Vec<ArrayRef>>, room: usize) -> usize {
        let asked: Vec<(FieldRef, Option<Instant>)> = fields.iter().map(|f| (f.clone(), Some(Instant::now()))).collect();
        made(fields.iter().zip(columns)).map_or(0, |(rows, columns)| self.take(path, &asked, rows, columns, room))
    }

    /// Holds a new file's columns, when there is `room` for them: how many bytes they take, or none.
    fn take(&self, path: &str, fields: &[(FieldRef, Option<Instant>)], rows: Vec<usize>, columns: Vec<Column>, room: usize) -> usize {
        let total = columns.iter().map(Column::bytes).sum();
        let own = columns.iter().zip(fields).filter(|(_, (_, asked))| asked.is_none()).map(|(c, _)| c.bytes()).sum();
        let mut s = self.state.lock().unwrap();
        if s.rows.contains_key(path) || !s.room(outer(path), total, own, room) {
            return 0;
        }
        s.hold(path, fields.iter().map(|(f, asked)| (f, *asked)), rows, columns);
        drop(s);
        crate::oom::wake(); // (the columns are in: the watch may need to give some back)
        total
    }
}

/// The columns a write kept of a file, `fields`' arrays in the order written, as `decode` would have them, and each batch's
/// rows. None when they can't be cut so.
fn made<'a>(columns: impl Iterator<Item = (&'a FieldRef, Vec<ArrayRef>)>) -> Option<(Vec<usize>, Vec<Column>)> {
    // The Parquet reader cuts a file into batches of `BATCH` rows, whatever its writes were cut at:
    // a later `load` of more of its columns must find the same batches, or it gives up.
    // (a column at a time, each one's copies let go of before the next's are made)
    let (mut held, mut rows) = (vec![], None::<Vec<usize>>);
    for (f, arrays) in columns {
        let cut = cut_batches(&arrays)?;
        drop(arrays);
        let lens: Vec<usize> = cut.iter().map(|a| a.len()).collect();
        if *rows.get_or_insert_with(|| lens.clone()) != lens {
            return None;
        }
        held.push(Column::new(f.data_type(), cut));
    }
    Some((rows?, held))
}

/// The hot columns a write keeps of the file it is writing, as the table holds them (`Hot::keeping`), which the cache
/// holds once the file is put (`put`), so its first reader finds it in memory. What it keeps counts as the cache's from
/// the batch it came with, on the line too, as a running decode's estimate does (`State::loading`): it takes no more than
/// the cache has room for, nor the files being written more than a `SHARE` of its budget together. A file past either
/// keeps none, and is loaded for its later reads as any other.
pub struct Keeping {
    hot: Arc<Hot>,
    line: Option<Arc<crate::ledger::Ledger>>,
    room: usize, // the cache's as the file was opened (`Hot::room_for`)
    columns: Vec<Kept>,
}

/// A column a write keeps: its place in the rows written, the type it is held as, when it was last asked for (`Col::asked`),
/// and what is kept of it.
struct Kept {
    at: usize,
    of: FieldRef,
    asked: Option<Instant>,
    arrays: Vec<ArrayRef>,
    bytes: usize,
}

impl Keeping {
    /// The part of the cache's budget the files being written keep at most, together: a query's grow can't take these
    /// bytes back, as it does a held column's. (Counted a file, 64 MB each, a big batch's file kept none: at TPC-H's
    /// scale 10, four columns of the 6 million rows a batch brings are 190 MB, and each of the next reads decoded them.)
    const SHARE: usize = 4;

    /// Keeps `b`'s hot columns. False when it keeps no more of the file, nor what it kept: no room, or a type that
    /// doesn't cast. Where the share of what only the node's own work reads is full, it keeps the others.
    pub fn keep(&mut self, b: &RecordBatch) -> bool {
        let cast = |k: &Kept| datafusion::arrow::compute::cast(b.column(k.at), k.of.data_type()).ok();
        let Some(new) = self.columns.iter().map(cast).collect::<Option<Vec<ArrayRef>>>() else { return false };
        // (its rows' own bytes: a batch is often a slice of a bigger one, whose whole buffers each slice would count again)
        let mut new: Vec<(ArrayRef, usize)> = new.into_iter().map(|a| { let bytes = crate::answer::values_size(&a); (a, bytes) }).collect();
        let bytes = loop {
            let bytes = new.iter().map(|(_, n)| n).sum::<usize>();
            let own = self.columns.iter().zip(&new).filter(|(k, _)| k.asked.is_none()).map(|(_, (_, n))| n).sum::<usize>();
            let mut s = self.hot.state.lock().unwrap();
            if s.writing + bytes <= self.hot.max / Self::SHARE && s.room(false, bytes, own, self.room) {
                (s.writing, s.own) = (s.writing + bytes, s.own + own);
                break bytes;
            }
            drop(s);
            if own == 0 || self.columns.iter().all(|k| k.asked.is_none()) {
                return false;
            }
            let mut asked = self.columns.iter().map(|k| k.asked.is_some()).collect::<Vec<_>>().into_iter();
            new.retain(|_| asked.next() == Some(true));
            self.let_go(|k| k.asked.is_none());
        };
        if let Some(line) = &self.line {
            line.cache_grew(bytes);
        }
        for (k, (a, bytes)) in self.columns.iter_mut().zip(new) {
            k.arrays.push(a);
            k.bytes += bytes;
        }
        true
    }

    /// The file is at `path`: the cache holds what was kept of it, when it fits in `room` (`Hot::room_for`, read while
    /// what it keeps is still counted). So a scan reads the file from here at once, and a merge's file takes the replaced
    /// files' place (`forget`), rather than each new file being read cold twice first.
    pub fn put(mut self, path: &str, room: usize) {
        let fields: Vec<(FieldRef, Option<Instant>)> = self.columns.iter().map(|k| (k.of.clone(), k.asked)).collect();
        let made = made(self.columns.iter_mut().map(|k| (&k.of, std::mem::take(&mut k.arrays)))); // (what was kept is counted still while the columns are made)
        self.let_go(|_| true);
        let held = made.map_or(0, |(rows, columns)| self.hot.take(path, &fields, rows, columns, room));
        if let Some(line) = &self.line {
            line.cache_grew(held); // (the columns are the cache's now, until the watch's next look counts them)
        }
    }

    /// Keeps no more of the columns `which` picks, nor counts them.
    fn let_go(&mut self, which: impl Fn(&Kept) -> bool) {
        let (gone, kept): (Vec<Kept>, Vec<Kept>) = std::mem::take(&mut self.columns).into_iter().partition(which);
        self.columns = kept;
        let bytes = |own: bool| gone.iter().filter(|k| !(own && k.asked.is_some())).map(|k| k.bytes).sum::<usize>();
        {
            let mut s = self.hot.state.lock().unwrap();
            (s.writing, s.own) = (s.writing - bytes(false), s.own - bytes(true));
        }
        if let Some(line) = &self.line {
            line.cache_shrank(bytes(false));
        }
    }
}

impl Drop for Keeping {
    fn drop(&mut self) { self.let_go(|_| true) }
}

/// A column's arrays as batches of `BATCH` rows, the last one shorter: slices of one concatenated array. (Each names the buffers
/// of its own strings alone: with all of the array's, a query over a hundred batches copied and dropped ten thousand names, and
/// a merged file's text took 20 ms to read where the same read from storage took 6.)
fn cut_batches(arrays: &[ArrayRef]) -> Option<Vec<ArrayRef>> {
    let refs: Vec<&dyn Array> = arrays.iter().map(|a| a.as_ref()).collect();
    let all = datafusion::arrow::compute::concat(&refs).ok()?;
    let n = all.len();
    let own = |a: ArrayRef| crate::answer::own_names(&a).unwrap_or(a);
    Some((0..n).step_by(BATCH).map(|at| own(all.slice(at, BATCH.min(n - at)))).collect())
}

impl State {
    /// Should a scan of this file decode it into the cache? Not on a lake's first read of it (a lake in memory: its first
    /// too), and only when there is room for it: for a file that didn't fit before, the room its decoded size took, not a
    /// guess of it (`need`), so a cache with no room for it doesn't decode it on every read and throw it away (a lake in
    /// memory guesses nothing here: its load reads the file's footer and decodes it only if that fits).
    fn tries(&mut self, key: &str, guess: usize, memory: bool, room: usize, waited: bool) -> bool {
        let need = self.need.get(key).copied();
        // (the share is an eighth of the budget, and the guess is of a whole file, when a view may read two columns of sixteen: the
        // footer says what those take, as the load reads it)
        let own = if waited { 0 } else { need.unwrap_or(1) };
        (memory || self.twice(key)) && self.room(outer(key), need.unwrap_or(if memory { 0 } else { guess }), own, room)
    }

    /// Notes that `key` decodes to `bytes` (or its footer says it would), which didn't fit (`need`). Bounded as `once` is:
    /// past [`NEED`] files one noted before is let go of, and is decoded again if it is read.
    fn needs(&mut self, key: String, bytes: usize) {
        if self.need.len() >= NEED && !self.need.contains_key(&key) {
            if let Some(any) = self.need.keys().next().cloned() {
                self.need.remove(&any);
            }
        }
        self.need.insert(key, bytes);
    }

    /// Has a scan read this file before (`key`'s file: whole, or any spread query's share of it)? (The first read only
    /// notes it: data read once isn't worth decoding twice.) By file, not by key: GCP 12-07 (TPC-DS SF10, 3 nodes), the
    /// members held `store_sales` as earlier spread queries' shares of it, and q17, which reads it whole, read it whole
    /// for the first time on its first run, loaded it after its second and ran cold three times (1.4 s; 1.1 s on one node).
    fn twice(&mut self, key: &str) -> bool {
        let path = base(key);
        if self.read_once.contains(path) || held(&self.rows, path) {
            return true;
        }
        self.once.push_back(path.to_string());
        self.read_once.insert(path.to_string());
        if self.once.len() > NEED {
            let gone = self.once.pop_front().expect("more than NEED");
            self.read_once.remove(&gone);
        }
        false
    }

    /// The file under `key` is held: `rows` a batch, and `columns`, `fields`' in turn, each with when it was last asked for (`Col::asked`).
    fn hold<'a>(&mut self, key: &str, fields: impl Iterator<Item = (&'a FieldRef, Option<Instant>)>, rows: Vec<usize>, columns: Vec<Column>) {
        self.rows.insert(key.to_string(), Arc::new(rows));
        for ((f, asked), column) in fields.zip(columns) {
            let c = Col { column: Arc::new(column), read: Instant::now(), asked };
            let (bytes, own) = (c.column.bytes(), c.own());
            let was = self.cols.insert((key.to_string(), f.name().clone()), c).map_or((0, 0), |was| (was.column.bytes(), was.own())); // (loaded twice)
            (self.used, self.own) = (self.used + bytes - was.0, self.own + own - was.1);
        }
    }

    /// The column under `key` is held no more.
    fn let_go(&mut self, key: &(String, String)) -> Option<Col> {
        let c = self.cols.remove(key)?;
        (self.used, self.own) = (self.used.saturating_sub(c.column.bytes()), self.own.saturating_sub(c.own()));
        if !self.cols.keys().any(|(file, _)| *file == key.0) {
            self.rows.remove(&key.0);
        }
        Some(c)
    }

    /// Is there room for `bytes` more, `own` of them only the node's own work's, after dropping columns unread for a minute
    /// (oldest first)? What the node's own work reads takes the place of its like alone, once that has its `share`.
    /// The lake's tables come first: a file `outside` it takes only the place of its like, and theirs is given up for a table's
    /// whenever it was read.
    fn room(&mut self, outside: bool, bytes: usize, own: usize, max: usize) -> bool {
        let max = max.saturating_sub(self.loading + self.writing); // (a decode running holds its estimate, `load`; a file being written what it keeps, `Keeping`)
        let over = |s: &State| (s.used.saturating_add(bytes) > max, own > 0 && s.own.saturating_add(own) > s.share);
        if over(self) == (false, false) {
            return true;
        }
        if bytes > max || own > self.share {
            return false; // (nothing it could let go of would do)
        }
        let gives = |k: &str, c: &Col| match (outside, outer(k)) {
            (true, false) => false,
            (false, true) => true,
            _ => c.read.elapsed() > IDLE,
        };
        let mut idle: Vec<_> = self.cols.iter().filter(|(k, c)| gives(&k.0, c)).map(|(k, c)| (!outer(&k.0), c.read, c.asked.is_some(), k.clone())).collect();
        idle.sort();
        for (_, _, asked, k) in idle {
            match over(self) {
                (false, false) => break,
                (false, true) if asked => continue,
                _ => self.let_go(&k),
            };
        }
        over(self) == (false, false)
    }
}

/// Whether a column's arrays are held outside the cache too: by a scan's `Held`, or a batch of them by a query. The
/// cache letting go of them frees nothing then.
fn held_elsewhere(column: &Arc<Column>) -> bool { Arc::strong_count(column) > 1 || column.arrays.iter().any(|a| Arc::strong_count(a) > 1) }

/// A file's name here: its path, and for a file read without its deleted rows, which deletes it
/// has (more rows deleted since: another entry, decoded again).
fn key(f: &DataFile, deletes: bool) -> String {
    if let Some(version) = &f.version {
        return outside_key(f, version); // (outside the lake a file may change under its name: another version, another key)
    }
    if !deletes || f.deletes.is_empty() {
        return f.path.clone();
    }
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    format!("{:?}", f.deletes).hash(&mut h);
    format!("{}#{:x}", f.path, h.finish())
}

/// `key` of a file outside the lake (no path in a lake holds `://`: `outer`). Its versions through one store begin alike (`Hot::changed`).
fn outside_key(f: &DataFile, v: &crate::data_file::Version) -> String { format!("{}@{}:{}", f.path, v.store, v.e_tag) }

/// Is a name here a file's outside the lake?
fn outer(key: &str) -> bool { key.contains("://") }

/// A name here's file: `key` without its deletes (or its cut).
fn base(key: &str) -> &str { key.rsplit_once('#').map_or(key, |(path, _)| path) }

/// Whether `path` is held here, whole or in part (as its path, `path#…` without its deleted rows: `key`, or a share: `cut_key`).
fn held(rows: &BTreeMap<String, Arc<Vec<usize>>>, path: &str) -> bool { rows.range(path.to_string()..).next().is_some_and(|(k, _)| base(k) == path) }

/// The name here of a spread query's share of a file by byte ranges (`spmd::deal`): its path and the ranges, its rows
/// held apart from the whole file's (which `put` may hold under its path). A cut file has no deletes (`key`'s `#`).
fn cut_key(f: &DataFile, cut: &[(u64, u64)]) -> String {
    let ranges: Vec<String> = cut.iter().map(|(from, to)| format!("{from}-{to}")).collect();
    format!("{}#{}", key(f, false), ranges.join(","))
}

/// `fields` of `file`, cast to their types (a column the file lacks, added to the table after it
/// was written, is null): rows per batch, and each field's arrays and their ranges. Its system
/// columns come from its lineage if it has one; with `deletes`, its deleted rows are left out.
/// First its footer says about what they decode to (`estimate`), and `fits` whether that has room: if not, nothing is
/// decoded, and the estimate is handed back (a file of a lake in memory was decoded in full and thrown away: at a
/// 0.25 GB `PONDRA_MEMORY_GB`, a second lineitem file of 248 MB, its decode taking the process from 1.1 to 1.58 GB).
/// One column is read at a time and copied into its own allocation (`whole`) before the next is read, so a decode
/// holds what it has kept and about twice one column, not twice the file's columns (7 of lineitem's decoded at once
/// took 248 MB to the cache and 519 MB to the process, at a 0.25 GB `PONDRA_MEMORY_GB`).
async fn decode(lake: &Lake, file: &DataFile, fields: &[FieldRef], deletes: bool, fits: impl FnOnce(usize) -> bool + Send + 'static, cut: Option<Vec<(u64, u64)>>) -> Result<std::result::Result<Decoded, usize>> {
    let format = crate::file_formats::of(file)?;
    anyhow::ensure!(cut.is_none() || (file.lineage.is_none() && (file.deletes.is_empty() || !deletes)), "{}: a share of a file by byte ranges is one with no lineage or deletes to read", file.path); // (`spmd::deal` cuts no other: their rows go by their place in the whole file)
    anyhow::ensure!(format.columns().is_some(), "{}: the hot tier decodes a file's columns, which the {} format's can't be", file.path, format.name()); // (before its bytes are read: it stays read from its file)
    let bytes = lake.object(&file.path).await?;
    let gone = if deletes && !file.deletes.is_empty() { crate::lake_scan::deleted_rows(lake, file).await? } else { vec![] };
    let (fields, lineage) = (fields.to_vec(), file.lineage);
    tokio::task::spawn_blocking(move || read_columns(format, bytes, &gone, &fields, lineage, fits, cut.as_deref())).await?
}

/// `file`, outside the lake, open with the bytes of its `fields` that `read_opened` reads (`cut`: as `decode`'s), of this `version` of it
/// and through the store that one was listed by. `Err`: there is no `room` for what its footer says they decode to, and they aren't read.
async fn fetched(lake: &Lake, file: &DataFile, version: &crate::data_file::Version, fields: &[FieldRef], cut: Option<Vec<(u64, u64)>>, room: impl FnOnce(usize) -> bool) -> Result<std::result::Result<Box<dyn OpenFile>, usize>> {
    let columns = crate::file_formats::of(file)?.columns().context("a format with columns")?;
    let of = crate::file_formats::Stored { store: crate::ext::opened_as(lake, &file.path, &version.store)?, path: crate::scan::listed(&file.path)?.prefix().clone(), bytes: file.bytes };
    let footer = columns.footer(&of, &version.e_tag).await?;
    let mut open = tokio::task::spawn_blocking(move || {
        let mut open = columns.open(footer)?;
        cut.iter().try_for_each(|cut| open.within(cut))?;
        anyhow::Ok(open)
    }).await??;
    let asked: Vec<usize> = roots(&open.schema(), fields, None, true).into_iter().flatten().collect();
    let takes = open.estimate(&asked);
    if !room(takes) {
        return Ok(Err(takes));
    }
    open.add(of.parts(&version.e_tag, open.lacks(&asked)).await?);
    Ok(Ok(open))
}

/// The column of a file (of `schema`) that each of `fields` is read from: none for one its `lineage` makes or the file lacks, or, of a file
/// `outside` the lake, has as another type.
fn roots(schema: &Schema, fields: &[FieldRef], lineage: Option<Lineage>, outside: bool) -> Vec<Option<usize>> {
    let made = |f: &FieldRef| lineage.is_some() && [crate::text::ROW_ID, crate::text::VERSION, crate::text::CREATED, crate::text::UPDATED].contains(&f.name().as_str());
    let fits = |f: &FieldRef, i: usize| !outside || as_it_is(schema.field(i).data_type(), f.data_type());
    fields.iter().map(|f| if made(f) { None } else { schema.index_of(f.name()).ok().filter(|&i| fits(f, i)) }).collect()
}

/// Is a column of type `file`, as a file outside the lake has it, one of type `table` with no more to it than how its texts are
/// kept? Its own reader turns any other into the table's its own way (a time of 96 bits, a struct's fields by their names).
fn as_it_is(file: &DataType, table: &DataType) -> bool {
    use DataType::*;
    match (file, table) {
        (Dictionary(_, file), table) => as_it_is(file, table),
        (Utf8 | LargeUtf8 | Utf8View, Utf8 | LargeUtf8 | Utf8View) | (Binary | LargeBinary | BinaryView, Binary | LargeBinary | BinaryView) => true,
        (file, table) => file == table && !file.is_nested(),
    }
}

/// `decode`'s reading, of a file's `bytes` (in `format`) whose rows `gone` are deleted; `cut`: only its rows a read of
/// these byte ranges reads.
fn read_columns(format: &dyn crate::file_formats::TableFileFormat, bytes: bytes::Bytes, gone: &[u64], fields: &[FieldRef], lineage: Option<Lineage>, fits: impl FnOnce(usize) -> bool, cut: Option<&[(u64, u64)]>) -> Result<std::result::Result<Decoded, usize>> {
    let mut file = format.columns().with_context(|| format!("{}: the hot tier decodes files' columns, which this format's aren't", format.name()))?.open(bytes.into())?;
    if let Some(cut) = cut {
        file.within(cut)?;
    }
    read_opened(file.as_ref(), gone, fields, lineage, fits, false)
}

/// `read_columns` of a file open already. `outside`: one outside the lake, a field of which that isn't as the table has it
/// (`as_it_is`) is held as nothing (`Column::unread`).
fn read_opened(file: &dyn OpenFile, gone: &[u64], fields: &[FieldRef], lineage: Option<Lineage>, fits: impl FnOnce(usize) -> bool, outside: bool) -> Result<std::result::Result<Decoded, usize>> {
    let roots = roots(&file.schema(), fields, lineage, outside);
    let guess = file.estimate(&roots.iter().flatten().copied().collect::<Vec<_>>());
    if !fits(guess) {
        return Ok(Err(guess));
    }
    // (which of a batch's rows are kept, the batch's first row being row `at` of the file)
    let keep = |at: u64, n: usize| {
        (!gone.is_empty()).then(|| {
            let mut next = gone.partition_point(|&g| g < at);
            BooleanArray::from_iter((at..at + n as u64).map(|i| {
                while next < gone.len() && gone[next] < i {
                    next += 1;
                }
                Some(gone.get(next) != Some(&i))
            }))
        })
    };
    // A field's arrays, a batch each, from `batches` (each one's rows pushed to `n`).
    let arrays = |f: &FieldRef, batches: &mut dyn Iterator<Item = Result<RecordBatch>>, n: &mut Vec<usize>| -> Result<Vec<ArrayRef>> {
        let (mut out, mut at) = (vec![], 0u64);
        for batch in batches {
            let batch = batch?;
            let c = datafusion::arrow::compute::cast(&column(&batch, f, lineage, at), f.data_type())?;
            out.push(match keep(at, batch.num_rows()) {
                Some(k) => datafusion::arrow::compute::filter(&c, &k)?,
                None => c,
            });
            n.push(batch.num_rows());
            at += batch.num_rows() as u64;
        }
        Ok(out)
    };
    let (mut out, mut rows) = ((0..fields.len()).map(|_| None).collect::<Vec<Option<Column>>>(), None::<Vec<usize>>);
    for (i, f) in fields.iter().enumerate() {
        let Some(root) = roots[i] else { continue };
        let mut n = vec![];
        let a = arrays(f, &mut file.read(&[root], BATCH)?, &mut n)?;
        if rows.get_or_insert_with(|| n.clone()) != &n {
            anyhow::bail!("{}: its columns read in batches of other sizes", f.name());
        }
        out[i] = Some(Column::new(f.data_type(), a));
    }
    // The batches' rows (a file none of whose fields are read: from a read of no column), and the fields made, not read.
    let rows = match rows {
        Some(rows) => rows,
        None => file.read(&[], BATCH)?.map(|b| Ok(b?.num_rows())).collect::<Result<Vec<_>>>()?,
    };
    for (i, f) in fields.iter().enumerate().filter(|(i, _)| roots[*i].is_none()) {
        if outside {
            out[i] = Some(Column::unread());
            continue;
        }
        let mut batches = rows.iter().map(|&n| Ok(RecordBatch::try_new_with_options(Arc::new(Schema::empty()), vec![], &RecordBatchOptions::new().with_row_count(Some(n)))?));
        let a = arrays(f, &mut batches, &mut vec![])?;
        out[i] = Some(Column::new(f.data_type(), a));
    }
    let mut at = 0u64;
    let rows = rows
        .iter()
        .map(|&n| {
            let kept = keep(at, n).map_or(n, |k| k.true_count());
            at += n as u64;
            kept
        })
        .collect();
    Ok(Ok((rows, out.into_iter().flatten().collect())))
}

/// What `decode` gives: each batch's rows, and each column.
type Decoded = (Vec<usize>, Vec<Column>);

/// A file's batches of one column copied into one allocation of their own (invariant 212), each buffer a piece of
/// it that says its own size. Kept in the decoder's buffers, the columns sat among its short-lived
/// ones in the allocator's pages, which a column alone then kept from being given back: the process
/// held about twice what the columns count. A buffer several batches share (the Parquet page their
/// strings point into, a dictionary's values) is copied once and stays shared: copying each
/// batch's strings out instead made joins on a low-cardinality string column carry and count a
/// copy per batch (TPC-H q12's build 3.4 times its memory, and slower). Slices of one array would
/// do the first, but each batch would then count the whole file's buffer as its own, and the
/// operators that budget their memory by what their batches hold would think them a file's size.
/// A buffer whose bytes repeat one 16-byte piece (a batch of one value: an empty string's views, a
/// column of zeros) is held once for every batch of the file that has it.
fn whole(arrays: Vec<ArrayRef>) -> Vec<ArrayRef> {
    use datafusion::arrow::array::make_array;
    use datafusion::arrow::buffer::{BooleanBuffer, Buffer, MutableBuffer, NullBuffer};
    const ALIGN: usize = 64;
    let datas: Vec<ArrayData> = arrays.iter().map(|a| a.to_data()).collect();
    let key = |b: &Buffer| (b.as_ptr() as usize, b.len());
    // A buffer that repeats one 16-byte piece is fixed by its length and that piece, so two such buffers
    // with the same ones hold the same bytes (Arrow buffers are immutable), and one copy serves both.
    // The comparison is a memcmp that stops at the first byte breaking the pattern, so it is cheap otherwise.
    fn repeats(s: &[u8]) -> Option<[u8; 16]> {
        (s.len() >= 2 * ALIGN && s[16..] == s[..s.len() - 16]).then(|| s[..16].try_into().unwrap())
    }
    let (mut at, mut distinct, mut total) = (HashMap::new(), vec![], 0);
    let mut repeated: HashMap<(usize, [u8; 16]), usize> = HashMap::new();
    datas.iter().for_each(|d| {
        buffers(d, &mut |b| {
            at.entry(key(b)).or_insert_with(|| {
                let piece = repeats(b.as_slice());
                if let Some(&offset) = piece.and_then(|p| repeated.get(&(b.len(), p))) {
                    return offset;
                }
                distinct.push(b.clone());
                total += b.len().next_multiple_of(ALIGN);
                let offset = total - b.len().next_multiple_of(ALIGN);
                if let Some(p) = piece {
                    repeated.insert((b.len(), p), offset);
                }
                offset
            });
        })
    });
    let mut arena = MutableBuffer::with_capacity(total);
    for b in &distinct {
        arena.extend_from_slice(b.as_slice());
        arena.resize(arena.len().next_multiple_of(ALIGN), 0);
    }
    let arena = Arc::new(Buffer::from(arena));
    let pieces: HashMap<(usize, usize), Buffer> = at
        .into_iter()
        .map(|((ptr, len), offset)| {
            let owner: Arc<dyn datafusion::arrow::alloc::Allocation> = arena.clone();
            // SAFETY: `offset..offset + len` is inside the arena (laid out above), which `owner` keeps alive.
            let p = unsafe { Buffer::from_custom_allocation(std::ptr::NonNull::new_unchecked(arena.as_ptr().add(offset) as *mut u8), len, owner) };
            ((ptr, len), p)
        })
        .collect();
    let piece = |b: &Buffer| pieces[&key(b)].clone();
    fn rebuild(d: &ArrayData, piece: &dyn Fn(&Buffer) -> Buffer) -> ArrayData {
        let buffers = d.buffers().iter().map(piece).collect();
        // SAFETY: the same bits, so the same count.
        let nulls = d.nulls().map(|n| unsafe { NullBuffer::new_unchecked(BooleanBuffer::new(piece(n.buffer()), n.offset(), n.len()), n.null_count()) });
        let children = d.child_data().iter().map(|c| rebuild(c, piece)).collect();
        // SAFETY: the same array, its buffers' bytes copied as they were (offsets, lengths and nulls kept).
        unsafe { d.clone().into_builder().buffers(buffers).nulls(nulls).child_data(children).build_unchecked() }
    }
    datas.iter().map(|d| make_array(rebuild(d, &piece))).collect()
}

/// Whether `files` hold `column` in about its order: each batch's range is on average at most an eighth of the
/// column's own (a table written in date order, a key loaded sorted), so a narrow range of it rules most batches out.
fn in_order(files: &[Held], column: &str) -> bool {
    let (mut lo, mut hi, mut widths, mut n) = (f64::INFINITY, f64::NEG_INFINITY, 0.0, 0usize);
    for file in files {
        let Some(r) = file.ranges.get(column) else { return false };
        let (Some(mins), Some(maxes)) = (numbers(&r[0]), numbers(&r[1])) else { return false };
        for (a, b) in mins.iter().zip(maxes.iter()) {
            if let (Some(a), Some(b)) = (a, b) {
                (lo, hi, widths, n) = (lo.min(a), hi.max(b), widths + (b - a), n + 1);
            }
        }
    }
    n > 1 && hi > lo && widths / n as f64 <= (hi - lo) / 8.0
}

/// A column's ranges as numbers (`ranges` keeps integers, dates and times).
fn numbers(a: &ArrayRef) -> Option<datafusion::arrow::array::Float64Array> {
    use datafusion::arrow::array::AsArray;
    use datafusion::arrow::compute::cast;
    let wide = match a.data_type() {
        DataType::Date32 => cast(a, &DataType::Int32).ok()?,
        t if t.is_temporal() => cast(a, &DataType::Int64).ok()?,
        _ => a.clone(),
    };
    Some(cast(&wide, &DataType::Float64).ok()?.as_primitive::<datafusion::arrow::datatypes::Float64Type>().clone())
}

/// A field of `batch`, whose first row is the file's `at`-th: a system column from the file's
/// lineage when it has one (as `lake_scan::adopted` gives it), else the file's column, or nulls.
fn column(batch: &RecordBatch, f: &FieldRef, lineage: Option<Lineage>, at: u64) -> ArrayRef {
    let n = batch.num_rows();
    match (lineage, f.name().as_str()) {
        (Some(l), crate::text::ROW_ID) => Arc::new(Int64Array::from_iter_values((0..n as i64).map(|i| l.first + at as i64 + i))),
        (Some(l), crate::text::VERSION) => Arc::new(Int64Array::from_value(l.version as i64, n)),
        (Some(l), crate::text::CREATED | crate::text::UPDATED) => Arc::new(TimestampMicrosecondArray::from_value(l.ms as i64 * 1000, n).with_timezone("UTC")),
        _ => batch.column_by_name(f.name()).cloned().unwrap_or_else(|| new_null_array(f.data_type(), n)),
    }
}

/// A table's Parquet files, read through the hot columns: files whose columns a scan needs are
/// all in memory come from there, the others from Parquet (with the scan's filters, to skip row
/// groups; a file with a lineage or deleted rows as `query::files_once` reads it), and are loaded
/// for next time.
pub struct HotFiles {
    pub lake: Arc<Lake>,
    pub files: Vec<DataFile>,
    pub schema: SchemaRef,
    pub meta: TableMeta, // (what reading a file takes of its table: its columns, their names, the key)
    pub known: Arc<HashMap<String, Known>>, // (what the planner knows of the table's columns: `Known`)
    pub cuts: Option<Arc<crate::scan::Ranges>>, // (a spread query's share of some files, by byte ranges of each: `spmd::deal`; else its session's)
    pub log: Vec<Piece>, // the rows its log holds by column, read beside the files
}

impl std::fmt::Debug for HotFiles {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { write!(f, "HotFiles({} files)", self.files.len()) }
}

#[async_trait::async_trait]
impl TableProvider for HotFiles {
    fn schema(&self) -> SchemaRef { self.schema.clone() }
    fn table_type(&self) -> TableType { TableType::Base }

    fn supports_filters_pushdown(&self, filters: &[&Expr]) -> datafusion::error::Result<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()]) // (they skip row groups; rows are filtered above)
    }

    async fn scan(&self, state: &dyn Session, projection: Option<&Vec<usize>>, filters: &[Expr], limit: Option<usize>) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        let schema = Arc::new(match projection {
            Some(p) => self.schema.project(p)?,
            None => self.schema.as_ref().clone(),
        });
        let deletes = self.meta.key.is_empty(); // (a keyed table's positions are older versions its own reads pass over)
        // A keyed table's files are this scan's whole list: nothing prunes it before the merge on read (`query::upsert_view`),
        // which a filter on any column but the key would get wrong. A filter this scan is given is its own, though, so a file
        // whose ranges rule one out holds no row the scan would keep, whatever column it names: it goes unopened. (An append
        // table's list comes pruned by the same ranges: `manifest::pruned`.)
        let files: Vec<&DataFile> = match deletes || filters.is_empty() {
            true => self.files.iter().collect(),
            false => {
                let keep = crate::manifest::keep(&self.files.iter().map(|f| f as &dyn crate::bounds::Ranged).collect::<Vec<_>>(), filters, &self.schema);
                let kept: Vec<&DataFile> = self.files.iter().zip(keep).filter_map(|(f, k)| k.then_some(f)).collect();
                crate::metrics::add(&self.lake.node.metrics.files_skipped, (self.files.len() - kept.len()) as u64);
                kept
            }
        };
        let log = self.log.iter().map(|p| p.read(&schema)).collect::<Result<_>>().map_err(|e| datafusion::error::DataFusionError::External(e.into()))?;
        let halves = Halves::of(&self.lake, state, schema, log, files, deletes, self.cuts.clone());
        let mut plans: Vec<Arc<dyn ExecutionPlan>> = vec![];
        let (plain, special): (Vec<&DataFile>, Vec<&DataFile>) = halves.cold.iter().copied().partition(|f| plain_file(f, deletes));
        // (a share by ranges is planned from its entry whatever its sizes: only that scan reads a file by ranges)
        let (planned, footed): (Vec<&DataFile>, Vec<&DataFile>) = plain.iter().copied().partition(|f| halves.cut(f).is_some() || crate::scan::sized(f, &self.schema));
        for planned in crate::scan::by_store(|p| self.lake.full(p), &planned) {
            // (planned from their entries: no footer is read to plan, and the opener reads each one it decodes)
            let table = crate::scan::own(|p| self.lake.full(p), &planned, &self.schema).map_err(|e| datafusion::error::DataFusionError::External(e.into()))?;
            let table = match &halves.cuts {
                Some(cuts) => crate::scan::cut(table, &planned, &cuts.by),
                None => table,
            };
            plans.push(halves.reading(told(table.scan(state, projection, filters, limit).await?, &self.known)?)?);
        }
        for footed in crate::scan::by_store(|p| self.lake.full(p), &footed) {
            crate::metrics::add(&self.lake.node.metrics.footers_planned, footed.len() as u64);
            let by_format = crate::file_formats::by_format(footed.iter().copied()).map_err(|e| datafusion::error::DataFusionError::External(e.into()))?;
            for (format, footed) in by_format {
                let urls = footed.iter().map(|f| crate::scan::listed(&self.lake.full(&f.path))).collect::<Result<Vec<_>, _>>()?;
                let options = crate::file_formats::listing(format, state);
                let config = ListingTableConfig::new_with_multi_paths(urls).with_listing_options(options).with_schema(self.schema.clone());
                let table = ListingTable::try_new(config)?.with_cache(state.runtime_env().cache_manager.get_file_statistic_cache());
                plans.push(halves.reading(told(table.scan(state, projection, filters, limit).await?, &self.known)?)?);
            }
        }
        if !special.is_empty() {
            let state = state.as_any().downcast_ref::<datafusion::execution::SessionState>().ok_or_else(|| datafusion::error::DataFusionError::Internal("a session without its state".into()))?;
            let ctx = datafusion::prelude::SessionContext::new_with_state(state.clone());
            let df = crate::query::files_once(&self.lake, &ctx, &special, &self.meta, &self.schema).await.map_err(|e| datafusion::error::DataFusionError::External(e.into()))?;
            let names: Vec<&str> = halves.schema.fields().iter().map(|f| f.name().as_str()).collect();
            plans.push(halves.reading(df.select_columns(&names)?.create_physical_plan().await?)?);
        }
        halves.beside(plans, widened(&self.known, &self.log, !self.files.is_empty()), state)
    }
}

/// The files of one scan: those whose columns of `schema` are held here, and the others, which it reads and starts the loads of.
struct Halves<'a> {
    lake: &'a Arc<Lake>,
    schema: SchemaRef,
    held: Vec<Held>,
    cold: Vec<&'a DataFile>,
    deletes: bool, // (`load`)
    waited: bool,  // (`Seen`)
    cuts: Option<Arc<crate::scan::Ranges>>, // (a share of some files by byte ranges: this scan's, or its session's, given to the reader of its files, `query::Pruned`)
    gate: LoadGate,
    /// What the loads wait on: the files of the scan's plan carry it (`reading`), so they start when the last copy of those files
    /// goes, with the query's plan. The scan lets go of its own copy as it ends (`beside`).
    holder: Arc<Gate>,
}

impl<'a> Halves<'a> {
    /// `files` as they are held now, after what is `held` beside them.
    fn of(lake: &'a Arc<Lake>, state: &dyn Session, schema: SchemaRef, held: Vec<Held>, files: impl IntoIterator<Item = &'a DataFile>, deletes: bool, cuts: Option<Arc<crate::scan::Ranges>>) -> Halves<'a> {
        let seen = state.config().get_extension::<Seen>();
        let cuts = cuts.or_else(|| state.config().get_extension::<crate::scan::Ranges>());
        if let Some(c) = &cuts {
            c.read.store(true, std::sync::atomic::Ordering::Relaxed);
        }
        let (go, gate) = tokio::sync::oneshot::channel::<()>();
        let waited = seen.as_ref().is_some_and(|s| s.waited);
        let mut halves = Halves { lake, schema, held, cold: vec![], deletes, waited, cuts, gate: futures::FutureExt::shared(gate), holder: Arc::new(Gate::new(go)) };
        let hot = self::of(lake); // (once a scan, not once a file)
        for f in files {
            let cut = halves.cut(f);
            // A scan of no columns reads no data: a plain file is its rows, from the catalog (no lookup, no load). (A share
            // of one by byte ranges: its row groups' rows, from its footer.)
            if halves.schema.fields().is_empty() && plain_file(f, deletes) && cut.is_none() {
                halves.held.push(Held::rows_only(f.rows));
                continue;
            }
            match Seen::get(seen.as_deref(), &hot, &cut.map_or_else(|| key(f, deletes), |c| cut_key(f, c)), &halves.schema) {
                Some(h) => halves.held.push(h),
                None => halves.cold.push(f),
            }
        }
        halves
    }

    fn cut(&self, f: &DataFile) -> Option<&Vec<(u64, u64)>> { self.cuts.as_ref()?.by.get(&f.path) }

    /// `plan`, which reads files of these: their loads wait for it.
    fn reading(&self, plan: Arc<dyn ExecutionPlan>) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> { gated(plan, &self.holder) }

    /// The scan: `plans`, which read the cold files, beside a source of the held ones, whose columns are `known` so. The loads start
    /// once the plan is gone; with no file to carry their gate, now.
    fn beside(self, mut plans: Vec<Arc<dyn ExecutionPlan>>, known: Arc<HashMap<String, Known>>, state: &dyn Session) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        if !self.cold.is_empty() {
            // (queries come first: what they hold now is off the cache's budget, so a node under load keeps its memory for them,
            // both bounded by `--memory-gb`; read once a scan, not once a file)
            let hot = of(self.lake);
            let room = hot.room_for(self.lake);
            for f in &self.cold {
                hot.load(self.lake.clone(), (*f).clone(), self.schema.fields().to_vec(), self.deletes, self.gate.clone(), self.cut(f).cloned(), room, self.waited); // (in the background: the next read has the file)
            }
        }
        if !self.held.is_empty() {
            let source = HotSource::new(self.schema.clone(), self.held, state.config().target_partitions().max(1), known, self.lake.node.metrics.clone());
            if !source.parts.is_empty() {
                plans.push(DataSourceExec::from_data_source(source));
            }
        }
        match plans.len() {
            0 => Ok(Arc::new(EmptyExec::new(self.schema))),
            _ => UnionExec::try_new(plans),
        }
    }
}

/// A scan of `files` of a table outside the lake, as `HotFiles` scans the lake's own: those held here, and the others as `read`
/// plans them (None: it can't, and nothing is scanned). A file that may have changed unseen since it was listed is read each time
/// (`DataFile::version`), and so is one with more to it than its own rows and columns (`DataFile::outside`).
pub(crate) async fn outside(lake: &Arc<Lake>, state: &dyn Session, schema: SchemaRef, files: &[DataFile], known: Arc<HashMap<String, Known>>, cuts: Option<Arc<crate::scan::Ranges>>, read: impl AsyncFnOnce(Vec<&DataFile>) -> datafusion::error::Result<Option<Arc<dyn ExecutionPlan>>>) -> datafusion::error::Result<Option<Arc<dyn ExecutionPlan>>> {
    let hot = of(lake);
    let (ours, others): (Vec<&DataFile>, Vec<&DataFile>) = files.iter().partition(|f| hot.on() && f.version.is_some() && f.outside.is_none());
    let halves = Halves::of(lake, state, schema, vec![], ours, true, cuts);
    halves.cold.iter().for_each(|f| hot.changed(f));
    let asked: Vec<&DataFile> = halves.cold.iter().copied().chain(others).collect();
    let mut plans = vec![];
    if !asked.is_empty() {
        let Some(plan) = read(asked).await? else { return Ok(None) };
        plans.push(halves.reading(plan)?);
    }
    halves.beside(plans, known, state).map(Some)
}

/// A scan's loads wait on this: a shared receiver, which opens (with `Ok`, or `Err` once the sender is gone) when the
/// last copy of the sender goes, with the scan's files (`gated`).
type LoadGate = futures::future::Shared<tokio::sync::oneshot::Receiver<()>>;

/// The sender a scan's loads wait for. Each file of the scan's plan holds an `Arc` of it (`gated`), so it goes when the
/// last of those files goes: with the query's plan, after its streams have ended, or when an EXPLAIN or a failed query
/// drops the plan. A plan kept past its query lets it go sooner (`open_gates`).
struct Gate(std::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>); // (held, never sent on: its going is the signal)

impl Gate {
    fn new(go: tokio::sync::oneshot::Sender<()>) -> Gate { Gate(std::sync::Mutex::new(Some(go))) }

    /// Let the loads go now, whoever still holds the plan.
    fn open(&self) { drop(self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take()); }
}

/// Let the loads of every scan in `plan` go (`Gate::open`), the plan kept. A spread query's member keeps its job's plan
/// for a while after its last step ran there, for a step run again or a stand-in (`spmd::Job`), and the share of its
/// files its scans had started to load waited until the job was forgotten, 30 s to a minute later: a query run again
/// within that read its share from its files on every member but the coordinator (GCP 12-02, TPC-H q19 on 3 nodes: two
/// members read 22 row groups of lineitem from files on the fourth run, the coordinator none).
pub(crate) fn open_gates(plan: &Arc<dyn ExecutionPlan>) {
    let _ = crate::optimize::execs_seen(plan, &mut |node| {
        if let Some(config) = node.downcast_ref::<DataSourceExec>().and_then(|scan| scan.data_source().downcast_ref::<FileScanConfig>()) {
            config.file_groups.iter().flat_map(|g| g.iter()).filter_map(|f| f.extension::<Arc<Gate>>()).for_each(|g| g.open());
        }
        Ok(TreeNodeRecursion::Continue)
    });
}

/// A file a scan reads as Parquet: no lineage, and no deleted rows to drop (`deletes`: the table's rows are read
/// without them, as a keyed table's are not).
fn plain_file(f: &DataFile, deletes: bool) -> bool { f.lineage.is_none() && (f.deletes.is_empty() || !deletes) }

/// Each file's batches dealt to `n` partitions in turn: the i-th batch, in the order the files hold them, goes to
/// partition `i % n`. Each batch is a (file, batch) pair; an empty partition is left out.
fn deal(files: &[Held], n: usize) -> Vec<Vec<(u32, u32)>> {
    let mut parts = vec![vec![]; n];
    let batches = files.iter().enumerate().flat_map(|(f, h)| (0..h.rows.len()).map(move |b| (f as u32, b as u32)));
    for (i, batch) in batches.enumerate() {
        parts[i % n].push(batch);
    }
    parts.retain(|p| !p.is_empty());
    parts
}

/// What the planner knows of a column of the batches: the table's least and greatest value and
/// how many values it holds, as the table gives them to the join order (`query::count`:
/// its files' footers and its sketch), so a filter or a join over the batches is sized alike there
/// and here. Without them DataFusion took a range of dates for every row, and a nation's name for
/// a fifth of the nations. They are the catalog's, the same on every node whatever it holds in
/// memory.
#[derive(Debug, Clone, Default)]
pub struct Known {
    range: Option<(ScalarValue, ScalarValue)>,
    distinct: Option<usize>,
}

impl Known {
    /// Says its distinct values in `c`, of a scan of `rows` rows: no more than those.
    pub(crate) fn count(&self, c: &mut ColumnStatistics, rows: usize) {
        if let Some(d) = self.distinct {
            c.distinct_count = Precision::Inexact(d.min(rows).max(1));
        }
    }
}

/// `known` of rows that hold each value of `column` once: as many values as there are rows.
pub(crate) fn each_once(known: Arc<HashMap<String, Known>>, column: &str) -> Arc<HashMap<String, Known>> {
    let mut known = Arc::unwrap_or_clone(known);
    known.entry(column.to_string()).or_default().distinct = Some(usize::MAX); // (`Known::count` holds it to the rows)
    Arc::new(known)
}

/// The types whose least and greatest value the planner is told (`known`, a log piece's `ends`): numbers, dates and times.
fn measured(t: &DataType) -> bool { t.is_numeric() || matches!(t, DataType::Date32 | DataType::Date64 | DataType::Timestamp(..)) }

/// A table's statistics as `Known`, by column name. Ranges only of numbers, dates and times: the
/// estimates measure no other (a string's least and greatest value sized nothing, and each plan
/// copied them at every step it asked for statistics).
pub fn known(stats: &datafusion::common::Statistics, schema: &Schema) -> HashMap<String, Known> {
    let column = |f: &FieldRef, c: &datafusion::common::ColumnStatistics| Known {
        range: c.min_value.get_value().cloned().zip(c.max_value.get_value().cloned()).filter(|(lo, hi)| measured(f.data_type()) && !lo.is_null() && !hi.is_null()),
        distinct: c.distinct_count.get_value().copied(),
    };
    schema.fields().iter().zip(&stats.column_statistics).map(|(f, c)| (f.name().clone(), column(f, c))).filter(|(_, k)| k.range.is_some() || k.distinct.is_some()).collect()
}

/// A table's Parquet files told what the planner knows of its columns' distinct values, as the hot
/// batches are told. The footers hold no distinct counts, so a GROUP BY over a table read cold was sized
/// at every input row, and a join built the big side instead of the groups.
fn told(plan: Arc<dyn ExecutionPlan>, known: &HashMap<String, Known>) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
    let Some(scan) = plan.downcast_ref::<DataSourceExec>() else { return Ok(plan) };
    let Some(config) = scan.data_source().downcast_ref::<FileScanConfig>() else { return Ok(plan) };
    if known.values().all(|k| k.distinct.is_none()) {
        return Ok(plan);
    }
    // (the statistics are the whole table's columns, unprojected: the file groups' and the config's alike)
    let names: Vec<String> = config.file_source.table_schema().table_schema().fields().iter().map(|f| f.name().clone()).collect();
    let fill = |stats: &Statistics| {
        let mut s = stats.clone();
        let rows = s.num_rows.get_value().copied();
        for (c, name) in s.column_statistics.iter_mut().zip(&names) {
            if let (Some(k), Some(rows), Precision::Absent) = (known.get(name), rows, &c.distinct_count) {
                k.count(c, rows);
            }
        }
        s
    };
    let groups: Vec<FileGroup> = config.file_groups.iter().map(|g| match g.file_statistics(None) {
        Some(s) => g.clone().with_statistics(Arc::new(fill(s))),
        None => g.clone(),
    }).collect();
    let built = FileScanConfigBuilder::from(config.clone()).with_file_groups(groups).with_statistics(fill(&config.statistics())).build();
    Ok(DataSourceExec::from_data_source(built))
}

/// A scan's plan with each file it reads holding the scan's gate (`Gate`), as a typed extension of the file: the loads the
/// scan starts wait until the last copy of those files goes, with the query's plan. The files are the same files in the same
/// groups, and no node is added, so the plan's shape and its EXPLAIN text are the same (an optimizer rule still sees the
/// scan it saw). DataFusion copies a file with its extensions when it splits or repartitions the groups, so a copy in
/// the optimized plan holds the gate too; a plan with no file reading Parquet holds none, and nothing waits for it.
fn gated(plan: Arc<dyn ExecutionPlan>, gate: &Arc<Gate>) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
    let plan = crate::optimize::execs_up(plan, &mut |node| {
        let Some(scan) = node.downcast_ref::<DataSourceExec>() else { return Ok(Transformed::no(node)) };
        let Some(config) = scan.data_source().downcast_ref::<FileScanConfig>() else { return Ok(Transformed::no(node)) };
        let groups: Vec<FileGroup> = config.file_groups.iter().map(|g| {
            let files = g.iter().map(|f| f.clone().with_extension(gate.clone())).collect::<Vec<_>>();
            let group = FileGroup::new(files);
            match g.file_statistics(None) {
                Some(s) => group.with_statistics(Arc::new(s.clone())),
                None => group,
            }
        }).collect();
        let built = FileScanConfigBuilder::from(config.clone()).with_file_groups(groups).build();
        Ok(Transformed::yes(DataSourceExec::from_data_source(built)))
    })?;
    Ok(plan.data)
}

/// The rows a scan leaves out of a file, by some of its columns: a key's.
type Leaves = (Arc<[usize]>, Arc<LeftOut>);

/// The hot batches of a scan, as DataFusion's memory source reads them (the same partitions in the same order, and
/// the same EXPLAIN text), skipping each batch the scan's filters rule out by its ranges. The filters stay above (rows
/// are filtered there): here they only skip batches, as a Parquet scan skips row groups. A dynamic filter (a join's
/// keys, a top-N's bound) is looked at again as it moves. A batch is put together only when it is read.
#[derive(Clone)]
struct HotSource {
    schema: SchemaRef,              // the scan's columns, before a projection pushed into it
    projection: Option<Vec<usize>>, // (indexes into `schema`)
    projected_schema: SchemaRef,    // `schema` projected: what each batch is
    files: Arc<Vec<Held>>,
    parts: Arc<Vec<Vec<(u32, u32)>>>, // each partition's batches, as (file, batch), in the order it reads them
    fetch: Option<usize>,
    predicate: Option<Arc<dyn PhysicalExpr>>,
    /// Each partition's statistics and then all of them, as the memory source works them out, kept
    /// once worked out: it adds up every column of every batch, and planning asks again at every
    /// step (a third of planning TPC-H q8 from memory). They don't change with the fetch or the
    /// predicate, only with the batches and the columns.
    stats: Arc<[std::sync::OnceLock<Arc<Statistics>>]>,
    /// What the planner knows of each column (`Known`), by name.
    known: Arc<HashMap<String, Known>>,
    /// The pruning predicate built from `predicate`, once it is (`None`: it couldn't be built, so every batch is kept).
    pruning: Arc<std::sync::OnceLock<Option<Arc<PruningPredicate>>>>,
    /// Its node's counters: the batches its scans skip are counted there (`Metrics::hot_skipped`).
    metrics: Arc<crate::metrics::Metrics>,
    /// The dynamic filters pushed in that a column of theirs could skip batches by (`shows`): the plan is shown them
    /// (`apply_expressions`), so the join making one fills it.
    shown: Arc<Vec<Arc<dyn PhysicalExpr>>>,
    /// Whether the batches hold a column in about its order (`in_order`), by name, once worked out: the copies share it.
    ordered: Arc<Mutex<HashMap<String, bool>>>,
    /// The rows each partition gave as it ran, past the batches it skipped (`output_rows`, as a file's scan counts them):
    /// EXPLAIN ANALYZE shows them, and a view's run adds them up under PONDRA_TRACE_RERUN (`rerun::scans_read`).
    ran: datafusion::physical_plan::metrics::ExecutionPlanMetricsSet,
    /// The keys of joins above it that it looks its rows up by, which drops them (`kept_keys::KeysInScan`).
    keys: Arc<Vec<Arc<KeptKeys>>>,
    /// Of each file, by a key's columns, the scan's, the keys whose rows it leaves out: a join's above it, which it does for it, or
    /// those of the files' newer rows (`left_out`). None: of no file any.
    out: Arc<Vec<Vec<Leaves>>>,
}

impl HotSource {
    /// A source reading `schema`'s columns of `files`, their batches dealt to `n` partitions (`deal`), on the node whose
    /// counters are `metrics`.
    fn new(schema: SchemaRef, files: Vec<Held>, n: usize, known: Arc<HashMap<String, Known>>, metrics: Arc<crate::metrics::Metrics>) -> HotSource {
        let parts = deal(&files, n);
        HotSource {
            projected_schema: schema.clone(),
            schema,
            projection: None,
            stats: stats_for(parts.len()),
            parts: Arc::new(parts),
            files: Arc::new(files),
            fetch: None,
            predicate: None,
            known,
            pruning: Default::default(),
            metrics,
            shown: Default::default(),
            ordered: Default::default(),
            ran: Default::default(),
            keys: Default::default(),
            out: Default::default(),
        }
    }

    /// The values the scan's `column` holds, the least and how many from it on; None where nothing tells, or for a type no key
    /// is looked up by.
    fn values(&self, column: usize) -> Option<(i64, usize)> {
        use datafusion::arrow::{array::AsArray, compute, datatypes::Int64Type};
        let field = self.schema.field(column);
        if !crate::kept_keys::told(field.data_type()) {
            return None;
        }
        let (mut least, mut most) = (i64::MAX, i64::MIN);
        for f in self.files.iter() {
            let ends = f.ranges.get(field.name())?;
            let whole = |i: usize| compute::cast(&ends[i], &DataType::Int64).ok();
            // (a file of NULLs alone, or of no rows, has none)
            least = least.min(compute::min(whole(0)?.as_primitive::<Int64Type>()).unwrap_or(least));
            most = most.max(compute::max(whole(1)?.as_primitive::<Int64Type>()).unwrap_or(most));
        }
        Some((least, usize::try_from(most.checked_sub(least)?).ok()?.checked_add(1)?))
    }

    /// The rows its partitions read.
    fn rows(&self) -> usize { self.parts.iter().flatten().map(|&(file, batch)| self.files[file as usize].rows[batch as usize]).sum() }

    /// The keys it looks its rows up by. (None with a fetch, which counts the rows it reads.)
    fn lookups(&self) -> Lookups {
        let read = self.projection_indices();
        let keys = self.keys.iter().filter(|_| self.fetch.is_none());
        Lookups(keys.filter_map(|k| Some((read.iter().position(|&c| c == k.column)?, k.clone()))).collect())
    }

    /// Whether a join filling `filter`, a dynamic filter pushed in, may rule batches out by their ranges: a column of
    /// its keys is held in about its order (`in_order`), so a narrow range of the keys is a few of the batches.
    fn shows(&self, filter: &Arc<dyn PhysicalExpr>) -> bool {
        DynamicFilterTracking::classify(filter).contains_dynamic_filter()
            && datafusion::physical_expr::utils::collect_columns(filter).iter().any(|c| {
                let mut ordered = self.ordered.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                *ordered.entry(c.name().to_string()).or_insert_with(|| in_order(&self.files, c.name()))
            })
    }

    /// A partition's batches as they are held, but those its filters rule out by their ranges, and the rows left out by their key (`later`:
    /// `Held::rest`'s).
    fn unread(&self, partition: usize, later: bool) -> impl Iterator<Item = datafusion::error::Result<Unread>> + Send + use<> {
        let list = self.parts[partition].clone();
        let projection = self.projection_indices();
        let files = self.files.clone();
        // (a fetch counts the rows it reads, so none is skipped then)
        let mut skip = match (&self.predicate, self.fetch) {
            (Some(predicate), None) => {
                let tracking = DynamicFilterTracking::classify(predicate);
                // (a predicate with no dynamic filter is the same for every partition, so they share one pruning predicate)
                let shared = (!tracking.contains_dynamic_filter()).then(|| self.pruning.clone());
                Some(Skip {
                    predicate: predicate.clone(),
                    tracking,
                    shared,
                    schema: self.schema.clone(),
                    files: files.clone(),
                    list: list.clone(),
                    keep: None,
                    next: 0,
                    gap: 1,
                    stats: Default::default(),
                    metrics: self.metrics.clone(),
                })
            }
            _ => None,
        };
        let out = self.out.clone();
        let mut at = 0; // (the next batch of the list)
        std::iter::from_fn(move || loop {
            let i = at;
            at += 1;
            let &(file, batch) = list.get(i)?;
            if skip.as_mut().is_some_and(|s| !s.keep(i)) {
                continue;
            }
            return Some(files[file as usize].rest(&projection, batch as usize, out.get(file as usize).map_or(&[], |out| out), later));
        })
    }

    /// What is waited for before its rows are read: the keys of those it leaves out, where it reads them itself.
    fn ready(&self, ctx: &Arc<datafusion::execution::TaskContext>) -> Option<futures::future::BoxFuture<'static, datafusion::error::Result<()>>> {
        let waits: Vec<_> = self.out.iter().flatten().filter_map(|(_, out)| out.ready(ctx)).collect();
        (!waits.is_empty()).then(|| Box::pin(async move { futures::future::try_join_all(waits).await.map(drop) }) as _)
    }

    /// Which of the source's columns those of the scan at `places` are.
    fn columns_of(&self, places: &[usize]) -> Option<Arc<[usize]>> {
        let columns = self.projection_indices();
        places.iter().map(|&c| columns.get(c).copied()).collect()
    }

    /// The scan's columns the source reads: its projection, or all of them.
    fn projection_indices(&self) -> Vec<usize> {
        self.projection.clone().unwrap_or_else(|| (0..self.schema.fields().len()).collect())
    }
}

/// What a statement's scans found held, each file's columns as its first scan found them: every later scan of them in the
/// statement reads them as that one did, from memory or from the file, though a load ends while the statement is planned
/// (the loads earlier queries started go once those are over, `Gate`). Two uses of one subplan are then alike (`reuse`), and
/// every node holds a copy alike: TPC-DS q14's `cross_items` and q27's rollup branches were held on one node and not on
/// another, as a load of `store_sales` or `store` ended between two scans of it, the nodes planned the query apart, and
/// it ran on one node (GCP 12-06, SF10 on 3 nodes, about once in every 10 runs while the tables loaded).
///
/// And whether someone waits for the statement (`waited`): what only the node's own work reads, a view kept current above
/// all, is held within a share (`OWN`). A session of no statement is the node's own work too: a fold, a merge, a check. (A scan
/// that plans a query of its own hands its statement's on: `query::Pruned::planned`.)
pub struct Seen {
    found: Mutex<HashMap<(String, Vec<(String, DataType)>), Option<Held>>>, // (by its type too: a file outside the lake may be read as two in one statement)
    waited: bool,
}

impl Seen {
    /// A statement's session given its own (`query::session_for`).
    pub fn onto(ctx: &datafusion::prelude::SessionContext, waited: bool) {
        ctx.state_ref().write().config_mut().set_extension(Arc::new(Seen { found: Mutex::default(), waited }));
    }

    /// `file`'s columns of `schema` as the statement's first scan of them found them (a session of no statement: as now).
    fn get(seen: Option<&Seen>, hot: &Hot, file: &str, schema: &SchemaRef) -> Option<Held> {
        let Some(seen) = seen else { return hot.get(file, schema, false) };
        let columns = schema.fields().iter().map(|f| (f.name().clone(), f.data_type().clone())).collect();
        let found = seen.found.lock().unwrap().entry((file.to_string(), columns)).or_insert_with(|| hot.get(file, schema, seen.waited)).clone();
        found
    }
}

/// What a hot scan reads, where its text doesn't say (`reuse::source`): the arrays of its columns, by where they are held,
/// its batches in each partition, its fetch and its filters. Two scans of one identity give the same rows.
pub(crate) fn identity(source: &dyn DataSource) -> Option<String> {
    let s = source.downcast_ref::<HotSource>()?;
    let columns = s.projection_indices();
    let held: Vec<Vec<usize>> = s.files.iter().map(|f| columns.iter().filter_map(|&c| f.columns.get(c)).map(|c| Arc::as_ptr(c) as usize).collect()).collect();
    let predicate = s.predicate.as_ref().map(|p| p.to_string());
    let keys: Vec<usize> = s.keys.iter().map(|k| Arc::as_ptr(k) as usize).collect(); // (what they drop is their joins')
    let out: Vec<Vec<(&[usize], usize)>> = s.out.iter().map(|f| f.iter().map(|(key, o)| (&key[..], Arc::as_ptr(o) as usize)).collect()).collect();
    Some(format!("hot {held:?} {:?} {:?} {predicate:?} {keys:?} {out:?}", s.parts, s.fetch))
}

/// `plan` as a scan of hot columns of which some are held narrow, and which reads all its rows.
fn narrowed(plan: &Arc<dyn ExecutionPlan>) -> Option<&HotSource> {
    let s = source(plan)?;
    let read = s.projection_indices();
    (s.fetch.is_none() && s.files.iter().any(|f| read.iter().any(|&c| f.columns.get(c).is_some_and(|c| c.narrow())))).then_some(s)
}

/// Whether `plan` is one (`unread::Sifts`).
pub(crate) fn narrow(plan: &Arc<dyn ExecutionPlan>) -> bool { narrowed(plan).is_some() }

/// Its partition's batches as they are held, for a step that reads few of their rows, and the keys it is to look them up by.
/// (`later`: `Held::rest`'s.)
pub(crate) fn unread(plan: &Arc<dyn ExecutionPlan>, partition: usize, later: bool) -> Option<(crate::unread::Batches, Lookups)> {
    let s = narrowed(plan)?;
    let output = datafusion::physical_plan::metrics::MetricBuilder::new(&s.ran).output_rows(partition);
    Some((Box::new(s.unread(partition, later).inspect(move |b| output.add(b.as_ref().map_or(0, |b| b.rows)))), s.lookups()))
}

/// `plan` as a hot scan that looks up the keys of `join` with its `column`; None for another step, or where it doesn't pay
/// (`kept_keys`).
pub(crate) fn asked(plan: &Arc<dyn ExecutionPlan>, column: usize, join: &crate::kept_keys::Asks) -> Option<Arc<dyn ExecutionPlan>> {
    let s = source(plan).filter(|s| s.fetch.is_none())?;
    let rows = s.rows();
    if rows < crate::kept_keys::LONG {
        return None;
    }
    let column = *s.projection_indices().get(column)?;
    let (least, span) = s.values(column)?;
    let keys = s.keys.iter().cloned().chain([join.keys(column, least, span, rows)?]).collect();
    Some(DataSourceExec::from_data_source(HotSource { keys: Arc::new(keys), ..s.clone() }))
}

/// `plan`'s columns as a hot scan holds them.
fn source(plan: &Arc<dyn ExecutionPlan>) -> Option<&HotSource> { plan.downcast_ref::<DataSourceExec>()?.data_source().downcast_ref::<HotSource>() }

/// Whether `plan` is a hot scan.
pub(crate) fn holds(plan: &Arc<dyn ExecutionPlan>) -> bool { source(plan).is_some() }

/// `plan` as a hot scan that leaves out the rows whose `key`, some of its columns, is one of `out`; None for another step.
pub(crate) fn leaving(plan: &Arc<dyn ExecutionPlan>, key: &[usize], out: &Arc<LeftOut>) -> Option<Arc<dyn ExecutionPlan>> {
    let s = source(plan).filter(|s| s.fetch.is_none())?;
    let key: Arc<[usize]> = s.columns_of(key)?;
    let of = |file: usize| s.out.get(file).into_iter().flatten().cloned().chain([(key.clone(), out.clone())]).collect();
    Some(DataSourceExec::from_data_source(HotSource { out: Arc::new((0..s.files.len()).map(of).collect()), stats: stats_for(s.parts.len()), ..s.clone() }))
}

/// Whether `plan` is one.
pub(crate) fn leaves(plan: &Arc<dyn ExecutionPlan>, key: &[usize], out: &Arc<LeftOut>) -> bool {
    let s = source(plan).filter(|s| s.fetch.is_none() && s.out.len() == s.files.len());
    s.is_some_and(|s| s.columns_of(key).is_some_and(|key| s.out.iter().all(|f| f.iter().any(|(of, o)| *of == key && Arc::ptr_eq(o, out)))))
}

/// What is waited for before a hot scan's rows are read (`HotSource::ready`); None for another step, or with nothing to wait for.
pub(crate) fn ready(plan: &Arc<dyn ExecutionPlan>, ctx: &Arc<datafusion::execution::TaskContext>) -> Option<futures::future::BoxFuture<'static, datafusion::error::Result<()>>> { source(plan)?.ready(ctx) }

/// The hot scans of `plans`, which read the same columns, as one of `partitions` partitions that gives their first `keep` columns;
/// and the plans that are none.
pub(crate) fn together(plans: Vec<Arc<dyn ExecutionPlan>>, keep: usize, partitions: usize) -> datafusion::error::Result<Vec<Arc<dyn ExecutionPlan>>> {
    let (hot, mut plans): (Vec<_>, Vec<_>) = plans.into_iter().partition(|p| source(p).is_some_and(|s| s.projection.is_none() && s.fetch.is_none()));
    let all: Vec<&HotSource> = hot.iter().filter_map(source).collect();
    let Some(first) = all.first() else { return Ok(plans) };
    let files = all.iter().flat_map(|s| s.files.iter().cloned()).collect();
    let out: Vec<Vec<_>> = all.iter().flat_map(|s| (0..s.files.len()).map(|file| s.out.get(file).cloned().unwrap_or_default())).collect();
    let out = if out.iter().all(Vec::is_empty) { vec![] } else { out };
    let one = HotSource::new(first.schema.clone(), files, partitions, first.known.clone(), first.metrics.clone());
    let projection: Vec<usize> = (0..keep).collect();
    let projected_schema = project_schema(&one.schema, Some(&projection))?;
    plans.push(DataSourceExec::from_data_source(HotSource { out: Arc::new(out), projection: Some(projection), projected_schema, ..one }));
    Ok(plans)
}

/// The filter pushed into a hot scan, as text (`Some(None)`: none); None for a source that isn't one (`chosen::scan`).
pub(crate) fn filter(source: &dyn DataSource) -> Option<Option<String>> { source.downcast_ref::<HotSource>().map(|s| s.predicate.as_ref().map(|p| p.to_string())) }

impl std::fmt::Debug for HotSource {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { write!(f, "HotSource({} partitions)", self.parts.len()) }
}

/// The statistics slots of a source: one per partition, and one for all of them.
fn stats_for(partitions: usize) -> Arc<[std::sync::OnceLock<Arc<Statistics>>]> { (0..=partitions).map(|_| std::sync::OnceLock::new()).collect() }

/// The rows, bytes and each projected column's nulls of the batches `list` names, worked out from what each column
/// counted as it was held (`Sizes`: no batch or array data is built). The bytes are what the arrays hold, each buffer
/// once (`whole`): the batches of a file share their strings' page, which each batch counted as its own made the page
/// count once for each batch (and a table of 100,000 short strings not light, `query::light`).
fn statistics_of(files: &[Held], list: impl Iterator<Item = (u32, u32)>, projection: &[usize]) -> Statistics {
    let (mut rows, mut bytes, mut nulls) = (0, 0, vec![0; projection.len()]);
    let mut listed: Vec<Vec<usize>> = vec![vec![]; files.len()]; // (each file's batches in the list)
    for (file, batch) in list {
        rows += files[file as usize].rows[batch as usize];
        listed[file as usize].push(batch as usize);
    }
    for (held, batches) in files.iter().zip(&listed).filter(|(_, b)| !b.is_empty()) {
        for (n, &c) in nulls.iter_mut().zip(projection) {
            let sizes = &held.columns[c].sizes;
            let mut counted = vec![false; sizes.bytes.len()];
            for &b in batches {
                *n += sizes.nulls[b];
                bytes += sizes.more[b];
                for &i in &sizes.holds[b] {
                    if !std::mem::replace(&mut counted[i as usize], true) {
                        bytes += sizes.bytes[i as usize];
                    }
                }
            }
        }
    }
    Statistics {
        num_rows: Precision::Exact(rows),
        total_byte_size: Precision::Exact(bytes),
        column_statistics: nulls
            .into_iter()
            .map(|null_count| ColumnStatistics { null_count: Precision::Exact(null_count), ..ColumnStatistics::new_unknown() })
            .collect(),
    }
}

impl DataSource for HotSource {
    fn open(&self, partition: usize, ctx: Arc<datafusion::execution::TaskContext>) -> datafusion::error::Result<datafusion::execution::SendableRecordBatchStream> {
        let projected = self.projected_schema.clone();
        if let Some(ready) = self.ready(&ctx) {
            let scan = self.clone();
            let rows = futures::TryFutureExt::try_flatten_stream(async move {
                ready.await?;
                scan.open(partition, ctx)
            });
            return Ok(Box::pin(datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(projected, rows)));
        }
        let output = datafusion::physical_plan::metrics::MetricBuilder::new(&self.ran).output_rows(partition);
        let keys = self.lookups();
        if !keys.0.is_empty() || !self.out.is_empty() {
            let mut sift = crate::unread::Sift::new(Box::new(self.unread(partition, false)), projected.clone(), BATCH, None);
            let sifted = futures::stream::poll_fn(move |cx| {
                let got = sift.poll(cx, &mut |b| {
                    let kept = keys.cut(&b, crate::in_turn::Kept::All);
                    b.kept(kept, None)
                });
                if let std::task::Poll::Ready(Some(Ok(b))) = &got {
                    output.add(b.num_rows());
                }
                got
            });
            let stream = datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(projected, sifted);
            return Ok(Box::pin(datafusion::physical_plan::coop::cooperative(stream)));
        }
        let mut left = self.fetch; // (the rows a fetch has left)
        let batches = self.unread(partition, false).map_while(move |b| {
            if left == Some(0) {
                return None;
            }
            let batch = match b.and_then(|b| b.whole(&projected)) {
                Ok(batch) => batch,
                Err(e) => return Some(Err(e)),
            };
            let rows = batch.num_rows();
            let batch = match left {
                Some(n) if rows > n => batch.slice(0, n), // (the fetch's last batch, cut)
                _ => batch,
            };
            left = left.map(|n| n.saturating_sub(rows));
            output.add(batch.num_rows());
            Some(Ok(batch))
        });
        let stream = datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(self.projected_schema.clone(), futures::stream::iter(batches));
        Ok(Box::pin(datafusion::physical_plan::coop::cooperative(stream)))
    }
    fn fmt_as(&self, t: datafusion::physical_plan::DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        // (the text DataFusion's memory source writes in each arm, so EXPLAIN reads as before)
        match t {
            datafusion::physical_plan::DisplayFormatType::Default | datafusion::physical_plan::DisplayFormatType::Verbose => {
                let sizes: Vec<usize> = self.parts.iter().map(|p| p.len()).collect();
                let limit = self.fetch.map_or(String::new(), |n| format!(", fetch={n}"));
                let newer = self.out.iter().flatten().map(|(_, out)| out.said()).max().unwrap_or_default();
                write!(f, "partitions={}, partition_sizes={sizes:?}{newer}{limit}", sizes.len())
            }
            datafusion::physical_plan::DisplayFormatType::TreeRender => {
                // (memory counts its batches as rows, and each batch's arrays of every column, the projected or not)
                let batches: usize = self.parts.iter().map(|p| p.len()).sum();
                let bytes: usize = self
                    .parts
                    .iter()
                    .flatten()
                    .map(|&(file, batch)| self.files[file as usize].columns.iter().map(|c| c.arrays[batch as usize].get_array_memory_size()).sum::<usize>())
                    .sum();
                writeln!(f, "format=memory")?;
                writeln!(f, "rows={batches}")?;
                writeln!(f, "bytes={bytes}")
            }
        }
    }
    fn output_partitioning(&self) -> datafusion::physical_plan::Partitioning { datafusion::physical_plan::Partitioning::UnknownPartitioning(self.parts.len()) }
    fn eq_properties(&self) -> datafusion::physical_expr::EquivalenceProperties { datafusion::physical_expr::EquivalenceProperties::new(self.projected_schema.clone()) }
    fn scheduling_type(&self) -> datafusion::physical_plan::execution_plan::SchedulingType { datafusion::physical_plan::execution_plan::SchedulingType::Cooperative }
    fn partition_statistics(&self, partition: Option<usize>) -> datafusion::error::Result<Arc<Statistics>> {
        let all = self.stats.len() - 1;
        let slot = match partition {
            Some(i) if i < all => &self.stats[i],
            None => &self.stats[all],
            Some(_) => return Ok(Arc::new(Statistics::new_unknown(&self.projected_schema))),
        };
        if let Some(s) = slot.get() {
            return Ok(s.clone());
        }
        let projection = self.projection_indices();
        let mut s = match partition {
            Some(i) => statistics_of(&self.files, self.parts[i].iter().copied(), &projection),
            None => statistics_of(&self.files, self.parts.iter().flatten().copied(), &projection),
        };
        if !self.out.is_empty() {
            s = s.to_inexact(); // (fewer, by the keys its joins have yet to read)
        }
        let names: Vec<&str> = projection.iter().map(|&i| self.schema.field(i).name().as_str()).collect();
        for (c, name) in s.column_statistics.iter_mut().zip(names) {
            let Some(k) = self.known.get(name) else { continue };
            if let Some((lo, hi)) = &k.range {
                (c.min_value, c.max_value) = (Precision::Inexact(lo.clone()), Precision::Inexact(hi.clone()));
            }
            if let Some(&rows) = s.num_rows.get_value() {
                k.count(c, rows);
            }
        }
        Ok(slot.get_or_init(|| Arc::new(s)).clone())
    }
    fn metrics(&self) -> datafusion::physical_plan::metrics::ExecutionPlanMetricsSet { self.ran.clone() }
    fn with_fetch(&self, limit: Option<usize>) -> Option<Arc<dyn DataSource>> {
        // (a fetch counts the rows it reads, and some of them are left out: the limit stays above)
        (limit.is_none() || self.out.is_empty()).then(|| Arc::new(HotSource { fetch: limit, ..self.clone() }) as _)
    }
    fn fetch(&self) -> Option<usize> { self.fetch }
    fn try_swapping_with_projection(&self, projection: &datafusion::physical_expr::projection::ProjectionExprs) -> datafusion::error::Result<Option<Arc<dyn DataSource>>> {
        // (a projection of plain columns: the batches and their order stay, and ranges go by name)
        let exprs = projection.iter().cloned().collect::<Vec<_>>();
        if !all_alias_free_columns(&exprs) {
            return Ok(None);
        }
        let all: Vec<usize> = (0..self.schema.fields().len()).collect();
        let columns = new_projections_for_columns(&exprs, self.projection.as_ref().unwrap_or(&all));
        let projected_schema = project_schema(&self.schema, Some(&columns))?;
        Ok(Some(Arc::new(HotSource { projection: Some(columns), projected_schema, stats: stats_for(self.parts.len()), ..self.clone() })))
    }
    fn try_pushdown_sort(&self, order: &[datafusion::physical_expr::PhysicalSortExpr]) -> datafusion::error::Result<datafusion::physical_plan::SortOrderPushdownResult<Arc<dyn DataSource>>> {
        // A top-N reads each partition's batches in the order its first key's ranges give, so its
        // bound is found in the first batches and the rest are skipped: the newest rows of a table
        // whose rows came oldest first, too. The sort above still sorts.
        use datafusion::physical_plan::SortOrderPushdownResult::{Inexact, Unsupported};
        if self.fetch.is_some() {
            return Ok(Unsupported); // (a fetch keeps the first rows: reordered, it would keep others)
        }
        let key = |o: &datafusion::physical_expr::PhysicalSortExpr| Some((self.schema.index_of(o.expr.downcast_ref::<datafusion::physical_expr::expressions::Column>()?.name()).ok()?, o.options.descending));
        let Some((key, desc)) = order.first().and_then(key) else { return Ok(Unsupported) };
        let mut parts = Vec::with_capacity(self.parts.len());
        for list in self.parts.iter() {
            let Some(ends) = list.iter().map(|&(file, batch)| self.files[file as usize].columns.get(key)?.about(batch as usize, desc)).collect::<Option<Vec<_>>>() else { return Ok(Unsupported) };
            let mut order: Vec<usize> = (0..list.len()).collect();
            // (by least value up, or greatest down; a batch of NULLs last)
            order.sort_by(|&a, &b| match ((!ends[a].is_null()).then_some(&ends[a]), (!ends[b].is_null()).then_some(&ends[b])) {
                (Some(x), Some(y)) => (if desc { y.partial_cmp(x) } else { x.partial_cmp(y) }).unwrap_or(std::cmp::Ordering::Equal),
                (x, y) => x.is_none().cmp(&y.is_none()),
            });
            parts.push(order.iter().map(|&i| list[i]).collect::<Vec<_>>());
        }
        Ok(Inexact { inner: Arc::new(HotSource { parts: Arc::new(parts), ..self.clone() }) })
    }
    fn try_pushdown_filters(&self, filters: Vec<Arc<dyn PhysicalExpr>>, _: &datafusion::common::config::ConfigOptions) -> datafusion::error::Result<FilterPushdownPropagation<Arc<dyn DataSource>>> {
        let below = vec![PushedDown::No; filters.len()];
        let schema = self.schema.clone();
        let skips = |f: &Arc<dyn PhysicalExpr>| DynamicFilterTracking::classify(f).contains_dynamic_filter() || datafusion::physical_expr::utils::collect_columns(f).iter().any(|c| schema.field_with_name(c.name()).is_ok_and(|f| crate::scan::has_bounds(f.data_type())));
        let useful: Vec<_> = filters.into_iter().filter(skips).collect();
        if useful.is_empty() {
            return Ok(FilterPushdownPropagation::with_parent_pushdown_result(below));
        }
        let shown: Vec<_> = self.shown.iter().cloned().chain(useful.iter().filter(|f| self.shows(f)).cloned()).collect();
        let predicate = datafusion::physical_expr::conjunction(self.predicate.iter().cloned().chain(useful));
        Ok(FilterPushdownPropagation::with_parent_pushdown_result(below).with_updated_node(Arc::new(HotSource { predicate: Some(predicate), pruning: Default::default(), shown: Arc::new(shown), ..self.clone() }) as Arc<dyn DataSource>))
    }
    fn apply_expressions(&self, f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> datafusion::error::Result<TreeNodeRecursion>) -> datafusion::error::Result<TreeNodeRecursion> {
        // Only the dynamic filters whose keys' ranges may skip batches are shown: a join or an aggregate builds its
        // dynamic filter only for a plan below it that shows it, and building every join's cost TPC-H from memory a
        // tenth, for batches a key range never rules out (a top-N keeps its bound up whoever reads it). Hidden, the
        // join's filter on a column held in order never filled: TPC-DS q72's inventory, held in date order, was read
        // whole past a join that keeps one year of its five (44.4 M rows of a member's 44.4 M, where Parquet's row
        // groups skipped to 8.4 M: GCP 12-05, SF10 on 3 nodes, the query 1.9 s cold and 2.5-3.2 s once its columns were held).
        for e in self.shown.iter() {
            if f(e)? == TreeNodeRecursion::Stop {
                return Ok(TreeNodeRecursion::Stop);
            }
        }
        Ok(TreeNodeRecursion::Continue)
    }
}

/// A top-N reads its hot scan in its first key's order through the filters, projections and
/// exchanges between them (DataFusion's own sort pushdown stops at a filter), so its bound is
/// tight after the first batches and the rest are skipped. Only the batches' order changes. A scan
/// of files is ordered as DataFusion orders one below a top-N with nothing between: each
/// partition's files by their statistics' ranges of the key, newest first for `DESC` (SmithDB
/// review K1), so the first files read set the bound and the rest are pruned as they open.
#[derive(Debug)]
pub struct TopFirst;

impl datafusion::physical_optimizer::PhysicalOptimizerRule for TopFirst {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _: &datafusion::common::config::ConfigOptions) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        use datafusion::common::tree_node::{Transformed, TransformedResult};
        crate::optimize::execs_down(plan, &mut |p| {
            let Some(sort) = p.downcast_ref::<datafusion::physical_plan::sorts::sort::SortExec>().filter(|s| s.fetch().is_some()) else { return Ok(Transformed::no(p)) };
            let order: Vec<_> = sort.expr().iter().map(|o| by_column(o, &sort.input().schema())).collect();
            Ok(match top_first(sort.input(), &order)? {
                Some(input) => Transformed::yes(replace_children_if_necessary(p.clone(), vec![input])?),
                None => Transformed::no(p),
            })
        })
        .data()
    }
    fn name(&self) -> &str { "hot_top_first" }
    fn schema_check(&self) -> bool { true }
}

/// `o` by its column, where it goes by a float's key (`sql_order`): what is read first goes by the column as well, as the two
/// differ in the places of two zeros and of a NaN with a sign.
fn by_column(o: &datafusion::physical_expr::PhysicalSortExpr, schema: &Schema) -> datafusion::physical_expr::PhysicalSortExpr {
    let key = o.expr.downcast_ref::<datafusion::physical_expr::ScalarFunctionExpr>().filter(|f| f.name() == "pondra_order_key");
    let float = key.and_then(|f| f.args().first()).filter(|c| c.data_type(schema).is_ok_and(|t| t.is_floating()));
    datafusion::physical_expr::PhysicalSortExpr { expr: Arc::clone(float.unwrap_or(&o.expr)), options: o.options }
}

/// `p` with the hot scan or the scan of files under it ordered for `order`, when only operators
/// that keep every row as it is lie between (a filter drops rows, never changes them).
fn top_first(p: &Arc<dyn ExecutionPlan>, order: &[datafusion::physical_expr::PhysicalSortExpr]) -> datafusion::error::Result<Option<Arc<dyn ExecutionPlan>>> {
    use datafusion::physical_plan::{filter::FilterExec, projection::ProjectionExec, repartition::RepartitionExec, SortOrderPushdownResult};
    if let Some(scan) = p.downcast_ref::<DataSourceExec>() {
        if !scan.data_source().is::<HotSource>() && !scan.data_source().is::<datafusion::datasource::physical_plan::FileScanConfig>() {
            return Ok(None);
        }
        return Ok(match scan.try_pushdown_sort(order)? {
            SortOrderPushdownResult::Exact { inner } | SortOrderPushdownResult::Inexact { inner } => Some(inner),
            SortOrderPushdownResult::Unsupported => None,
        });
    }
    // (the order's columns by their places in the operator's input: a filter's kept ones, a projection's plain ones)
    let at = |o: &datafusion::physical_expr::PhysicalSortExpr| o.expr.downcast_ref::<datafusion::physical_expr::expressions::Column>().map(|c| c.index());
    let places: Vec<(usize, datafusion::arrow::compute::SortOptions)> = if let Some(f) = p.downcast_ref::<FilterExec>() {
        order.iter().map_while(|o| Some((f.projection().as_ref().map_or(at(o), |kept| kept.get(at(o)?).copied())?, o.options))).collect()
    } else if let Some(x) = p.downcast_ref::<ProjectionExec>() {
        order.iter().map_while(|o| Some((x.expr().get(at(o)?)?.expr.downcast_ref::<datafusion::physical_expr::expressions::Column>()?.index(), o.options))).collect()
    } else if p.downcast_ref::<RepartitionExec>().is_some() || p.downcast_ref::<UnionExec>().is_some() {
        order.iter().map_while(|o| Some((at(o)?, o.options))).collect()
    } else {
        vec![]
    };
    if places.is_empty() {
        return Ok(None); // (an operator that may change rows, or a first key that isn't one of its input's columns)
    }
    // (each input by its own names: a union's inputs may name a column apart; every scan under it that can be ordered is)
    let children: Vec<Arc<dyn ExecutionPlan>> = p.children().into_iter().cloned().collect();
    let mut ordered = false;
    let mut inputs = Vec::with_capacity(children.len());
    for c in &children {
        let schema = c.schema();
        let below: Vec<_> = places.iter().map(|&(i, options)| datafusion::physical_expr::PhysicalSortExpr { expr: Arc::new(datafusion::physical_expr::expressions::Column::new(schema.field(i).name(), i)), options }).collect();
        let o = top_first(c, &below)?;
        ordered |= o.is_some();
        inputs.push(o.unwrap_or_else(|| c.clone()));
    }
    ordered.then(|| replace_children_if_necessary(p.clone(), inputs)).transpose()
}

/// Which of a partition's batches its scan's predicate may match, worked out again when a dynamic
/// filter in it moves. A predicate with no dynamic filter is built into its pruning predicate once for the whole scan
/// and shared by its partitions (`shared`); one with a dynamic filter is built again as the filter moves.
struct Skip {
    predicate: Arc<dyn PhysicalExpr>,
    tracking: DynamicFilterTracking,
    shared: Option<Arc<std::sync::OnceLock<Option<Arc<PruningPredicate>>>>>, // (the scan's pruning predicate, when the predicate is static)
    schema: SchemaRef,
    files: Arc<Vec<Held>>,
    list: Vec<(u32, u32)>, // the partition's batches, as (file, batch), in the order it reads them
    keep: Option<Vec<bool>>,
    next: usize, // (the batch from which a moved filter is looked at again)
    gap: usize,
    stats: Mutex<HashMap<String, Option<crate::scan::Bounds>>>, // (the partition's ranges of a column, made when first asked)
    metrics: Arc<crate::metrics::Metrics>, // (its node's: the batches skipped are counted there)
}

impl Skip {
    fn keep(&mut self, i: usize) -> bool {
        let again = match self.keep {
            None => true,
            Some(_) => i >= self.next && self.tracking.watcher().is_some_and(|w| w.changed()),
        };
        if again {
            // (a predicate the ranges can't decide, or that fails to build, keeps every batch)
            let build = || PruningPredicateBuilder::new().with_file_schema(self.schema.clone()).build(self.predicate.clone());
            let pruning = match &self.shared {
                Some(once) => once.get_or_init(build).clone(),
                None => build(),
            };
            let keep: Vec<bool> = pruning.and_then(|p| p.prune(&*self).ok()).unwrap_or_default();
            // Looking again costs as much as a batch: soon at first, then ever later (a top-N
            // moves its bound after every batch; read in its order, the first batches set it).
            self.next = i + self.gap;
            self.gap = (self.gap * 2).min(64);
            self.keep = Some(keep);
        }
        let keep = self.keep.as_ref().and_then(|k| k.get(i)).copied().unwrap_or(true);
        if !keep {
            self.metrics.hot_skipped.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        keep
    }

    /// The partition's batches' ranges of `column` (one per batch), if it has them.
    fn ranges(&self, column: &str) -> Option<crate::scan::Bounds> {
        let mut stats = self.stats.lock().unwrap();
        stats
            .entry(column.to_string())
            .or_insert_with(|| {
                // (a run of one file's batches in order is one slice: a partition holds hundreds)
                let mut runs: Vec<(&crate::scan::Bounds, usize, usize)> = Vec::new();
                for &(file, batch) in &self.list {
                    let r = self.files[file as usize].ranges.get(column)?;
                    let batch = batch as usize;
                    match runs.last_mut() {
                        Some((last, start, len)) if Arc::ptr_eq(last, r) && *start + *len == batch => *len += 1,
                        _ => runs.push((r, batch, 1)),
                    }
                }
                let each: Vec<[ArrayRef; 4]> = runs.iter().map(|(r, i, n)| std::array::from_fn(|k| r[k].slice(*i, *n))).collect();
                let all = |k: usize| datafusion::arrow::compute::concat(&each.iter().map(|r| r[k].as_ref()).collect::<Vec<_>>()).ok();
                Some(Arc::new([all(0)?, all(1)?, all(2)?, all(3)?]))
            })
            .clone()
    }
}

impl PruningStatistics for Skip {
    fn min_values(&self, column: &datafusion::common::Column) -> Option<ArrayRef> { self.ranges(column.name()).map(|r| r[0].clone()) }
    fn max_values(&self, column: &datafusion::common::Column) -> Option<ArrayRef> { self.ranges(column.name()).map(|r| r[1].clone()) }
    fn num_containers(&self) -> usize { self.list.len() }
    fn null_counts(&self, column: &datafusion::common::Column) -> Option<ArrayRef> { self.ranges(column.name()).map(|r| r[2].clone()) }
    fn row_counts(&self) -> Option<ArrayRef> { self.list.first().and_then(|&(file, _)| self.files[file as usize].ranges.keys().next().cloned()).and_then(|c| self.ranges(&c)).map(|r| r[3].clone()) }
    fn contained(&self, _: &datafusion::common::Column, _: &HashSet<datafusion::common::ScalarValue>) -> Option<BooleanArray> { None }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use datafusion::arrow::array::{AsArray, StringViewArray};
    use datafusion::arrow::datatypes::Int64Type;

    /// A scan of hot columns as a table.
    #[derive(Debug)]
    struct Table(HotSource);

    #[async_trait::async_trait]
    impl TableProvider for Table {
        fn schema(&self) -> SchemaRef { self.0.schema.clone() }
        fn table_type(&self) -> TableType { TableType::Base }
        async fn scan(&self, _: &dyn Session, projection: Option<&Vec<usize>>, _: &[Expr], _: Option<usize>) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
            let projected_schema = project_schema(&self.0.schema, projection)?;
            Ok(DataSourceExec::from_data_source(HotSource { projection: projection.cloned(), projected_schema, stats: stats_for(self.0.parts.len()), ran: Default::default(), ..self.0.clone() }))
        }
    }

    /// `batches` as a table held in memory, read in two partitions.
    pub(crate) fn table(batches: &[RecordBatch]) -> Arc<dyn TableProvider> {
        let schema = batches[0].schema();
        let columns: Vec<Arc<Column>> = (0..schema.fields().len()).map(|c| Arc::new(Column::new(schema.field(c).data_type(), batches.iter().map(|b| b.column(c).clone()).collect()))).collect();
        let ranges = schema.fields().iter().zip(&columns).filter_map(|(f, c)| Some((f.name().clone(), c.ranges.clone()?))).collect();
        let held = Held { columns, rows: Arc::new(batches.iter().map(|b| b.num_rows()).collect()), ranges: Arc::new(ranges) };
        Arc::new(Table(HotSource::new(schema, vec![held], 2, Default::default(), Default::default())))
    }

    /// Memory held by a column's arrays: each buffer once (string views of one page share its buffer).
    fn size(arrays: &[ArrayRef]) -> usize { Sizes::of(arrays, arrays[0].data_type()).total() }

    /// A held column's batches, as a scan reads them.
    fn read(c: &Column) -> Vec<ArrayRef> { (0..c.arrays.len()).map(|i| c.cell(i).read(None).unwrap()).collect() }

    /// A file a scan read once is loaded the next time it is read; past `NEED` files read once since, it is forgotten (read
    /// once again). Each look is one lookup: a plan of 100,000 cold files took 14 s when each scanned the list.
    #[test]
    fn a_file_read_once_is_loaded_when_read_again_until_forgotten() {
        let mut s = State::default();
        assert!(!s.twice("a") && s.twice("a"), "read once, then again");
        for i in 0..NEED {
            assert!(!s.twice(&format!("f{i}")));
        }
        assert_eq!((s.once.len(), s.read_once.len()), (NEED, NEED));
        assert!(!s.twice("a"), "forgotten past NEED files");
        assert!(s.twice(&format!("f{}", NEED - 1)) && !s.read_once.contains("f0"), "the newest kept, the oldest gone");
        // By file: a spread query's share of it read once, then the file whole (or another share), is read twice.
        assert!(!s.twice("b#0-10,20-30") && s.twice("b"), "a share read once, then the whole file");
        assert!(!s.twice("c") && s.twice("c#10-20"), "the whole file read once, then a share");
        s.rows.insert("d#0-10".into(), Arc::new(vec![]));
        assert!(s.twice("d"), "a share held: the file is read again");
    }

    /// SmithDB review K1: a top-N reads a table's files newest first through a filter and a projection (DataFusion's own
    /// sort pushdown stops at the filter), each partition's files by their statistics' ranges of the key, so the first
    /// files read set its bound and the rest are pruned as they open. The balance of files over partitions stays.
    #[test]
    fn a_top_n_reads_a_tables_files_newest_first() {
        use datafusion::physical_expr::{expressions::{col, lit, BinaryExpr, Column}, LexOrdering, PhysicalSortExpr};
        use datafusion::physical_plan::{filter::FilterExec, projection::{ProjectionExec, ProjectionExpr}, sorts::sort::SortExec};
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, true), Field::new("t", DataType::Int64, true)]));
        let file = |name: &str, lo: i64| {
            let range = |lo: i64, hi: i64| ColumnStatistics { min_value: Precision::Exact(ScalarValue::Int64(Some(lo))), max_value: Precision::Exact(ScalarValue::Int64(Some(hi))), null_count: Precision::Exact(0), ..ColumnStatistics::new_unknown() };
            let stats = Statistics { num_rows: Precision::Exact(10), total_byte_size: Precision::Absent, column_statistics: vec![range(0, 9), range(lo, lo + 9)] };
            datafusion::datasource::listing::PartitionedFile::new(name, 100).with_statistics(Arc::new(stats))
        };
        // (two partitions, as `scan::Files::plan` deals them: each one's files oldest first)
        let groups = vec![FileGroup::new(vec![file("a", 0), file("c", 20), file("e", 40)]), FileGroup::new(vec![file("b", 10), file("d", 30)])];
        let source = Arc::new(datafusion::datasource::physical_plan::ParquetSource::new(schema.clone()));
        let scan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(FileScanConfigBuilder::new(datafusion::execution::object_store::ObjectStoreUrl::local_filesystem(), source).with_file_groups(groups).build());
        let positive = Arc::new(BinaryExpr::new(col("v", &schema).unwrap(), datafusion::logical_expr::Operator::Gt, lit(0i64)));
        let filter: Arc<dyn ExecutionPlan> = Arc::new(FilterExec::try_new(positive, scan).unwrap());
        // (a projection that moves the key: the order is the scan's column by its place there)
        let moved: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(vec![ProjectionExpr::new(Arc::new(Column::new("t", 1)), "at".to_string()), ProjectionExpr::new(Arc::new(Column::new("v", 0)), "v".to_string())], filter).unwrap());
        let order = |desc: bool| LexOrdering::new(vec![PhysicalSortExpr { expr: Arc::new(Column::new("at", 0)), options: datafusion::arrow::compute::SortOptions { descending: desc, nulls_first: desc } }]).unwrap();
        let files = |plan: &Arc<dyn ExecutionPlan>| -> Vec<Vec<String>> {
            let mut p = plan.clone();
            while p.downcast_ref::<DataSourceExec>().is_none() {
                p = p.children()[0].clone();
            }
            let config = p.downcast_ref::<DataSourceExec>().unwrap().data_source().downcast_ref::<FileScanConfig>().unwrap().clone();
            config.file_groups.iter().map(|g| g.files().iter().map(|f| f.object_meta.location.to_string()).collect()).collect()
        };
        for (desc, want) in [(true, [vec!["e", "c", "a"], vec!["d", "b"]]), (false, [vec!["a", "c", "e"], vec!["b", "d"]])] {
            let top: Arc<dyn ExecutionPlan> = Arc::new(SortExec::new(order(desc), moved.clone()).with_fetch(Some(3)));
            let got = datafusion::physical_optimizer::PhysicalOptimizerRule::optimize(&TopFirst, top, &Default::default()).unwrap();
            assert_eq!(files(&got), want, "descending {desc}: each partition's files by the key's range, the partitions as they were");
        }
        let unordered: Arc<dyn ExecutionPlan> = Arc::new(SortExec::new(order(true), moved.clone()));
        let kept = datafusion::physical_optimizer::PhysicalOptimizerRule::optimize(&TopFirst, unordered, &Default::default()).unwrap();
        assert_eq!(files(&kept)[0], ["a", "c", "e"], "a sort of every row: its files as they were");
    }

    fn names_and_types(fields: Vec<FieldRef>) -> Vec<(String, DataType)> {
        fields.iter().map(|f| (f.name().to_string(), f.data_type().clone())).collect()
    }

    /// A file whose columns didn't fit isn't decoded again while the room it took isn't free (L3, 11-02: a whole-table
    /// fetch of SF5's lineitem took 70% more server CPU once the cache filled, decoding the files it had no room for on every
    /// read), in a lake on disk or in memory; once there is room, it is.
    #[test]
    fn a_file_that_didnt_fit_isnt_decoded_again_until_its_room_is_free() {
        for memory in [false, true] {
            let mut s = State::default();
            if !memory {
                assert!(!s.tries("f", 10, memory, 100, true), "the first read only notes the file");
            }
            assert!(s.tries("f", 10, memory, 100, true), "then a guess that fits is tried");
            s.need.insert("f".into(), 150); // (its load found it decodes to 150)
            assert!(!s.tries("f", 10, memory, 100, true), "memory {memory}: no room for 150, so no decode");
            assert!(s.tries("f", 10, memory, 200, true), "memory {memory}: room for it now");
        }
    }

    /// A decode running holds its estimate (11-07 audit L6): another file's load has only the room left beside it.
    #[test]
    fn a_running_decode_holds_its_estimate() {
        let mut s = State { loading: 60, ..Default::default() };
        assert!(!s.room(false, 50, 0, 100) && s.room(false, 40, 0, 100));
        s.loading = 0;
        assert!(s.room(false, 100, 0, 100), "once it's over, the room is the cache's again");
    }

    /// The lake's own tables come first in the one budget: a file outside it takes the room that is free and its like's, never a
    /// table's columns, however long ago those were read; a table takes an outside file's, however lately that was read.
    #[test]
    fn a_file_outside_the_lake_takes_no_tables_room() {
        let hot = Hot { max: 1 << 30, own: false, memory: false, state: Default::default(), slots: Slots::default() };
        let column = || -> Vec<ArrayRef> { vec![Arc::new(datafusion::arrow::array::Float64Array::from_iter_values((0..1000).map(|i| i as f64 / 7.0)))] };
        ["data/t/a.parquet", "file:///x/a.parquet@:1", "file:///x/b.parquet@:1"].iter().for_each(|f| hot.held(f, "v", column()));
        let mut s = hot.state.lock().unwrap();
        let (all, one) = (s.used, s.used / 3);
        let Some(long_ago) = Instant::now().checked_sub(IDLE * 2) else { return }; // (a machine just started)
        s.cols.values_mut().for_each(|c| c.read = long_ago);
        assert!(!s.room(true, 2 * one + 8, 0, 2 * one) && s.used == all, "more than there is: nothing is let go of");
        assert!(!s.room(true, 2 * one + 8, 0, all) && s.rows.len() == 1 && s.rows.contains_key("data/t/a.parquet"), "its like's alone");
        drop(s);
        ["file:///x/a.parquet@:1", "file:///x/b.parquet@:1"].iter().for_each(|f| hot.held(f, "v", column()));
        let mut s = hot.state.lock().unwrap();
        assert!(!s.room(true, one, 0, all) && s.used == all, "read a moment ago: an outside file's stays for another");
        s.needs("file:///x/c.parquet@:1".into(), usize::MAX);
        assert!((0..3).all(|_| !s.tries("file:///x/c.parquet@:1", 0, false, all, true)) && s.used == all, "one that isn't to be decoded: no load of it");
        s.cols.values_mut().for_each(|c| c.read = long_ago);
        s.cols.iter_mut().filter(|(k, _)| outer(&k.0)).for_each(|(_, c)| c.read = Instant::now());
        assert!(s.room(false, one, 0, all) && s.rows.contains_key("data/t/a.parquet") && s.rows.len() == 2, "a table's takes an outside file's first");
    }

    /// A file that didn't fit was never held, so a commit that replaced it lets go of what was noted for it all the same
    /// (11-03 audit M3: in a lake on disk such entries stayed for the node's life), with or without its deleted rows.
    #[test]
    fn a_replaced_file_that_didnt_fit_is_let_go_of() {
        let hot = Hot { max: 1 << 30, own: false, memory: false, state: Default::default(), slots: Slots::default() };
        let noted = ["data/t/a.parquet", "data/t/a.parquet#2", "data/t/b.parquet"];
        hot.state.lock().unwrap().need.extend(noted.map(|k| (k.to_string(), 150)));
        hot.forget(&[("data/t/a.parquet".to_string(), 1)]);
        assert_eq!(hot.state.lock().unwrap().need.keys().collect::<Vec<_>>(), ["data/t/b.parquet"]);
        let mut s = State::default();
        (0..NEED + 10).for_each(|i| s.needs(format!("data/t/{i}.parquet"), 150));
        s.needs("data/t/0.parquet".into(), 160);
        assert_eq!(s.need.len(), NEED, "bounded");
    }

    #[test]
    fn put_holds_a_file_in_the_readers_batches() {
        let hot = Hot { max: 1 << 30, own: false, memory: false, state: Default::default(), slots: Slots::default() };
        // Three writes of different sizes: the file is still read in batches of 8,192 rows.
        let pieces = [(0i64, 5_000i64), (5_000, 20_000), (25_000, 3)];
        let ints: Vec<ArrayRef> = pieces.iter().map(|&(from, n)| Arc::new(Int64Array::from_iter_values(from..from + n)) as ArrayRef).collect();
        let strings: Vec<ArrayRef> = pieces.iter().map(|&(from, n)| Arc::new(StringViewArray::from_iter_values((from..from + n).map(|v| format!("s{v}")))) as ArrayRef).collect();
        let fields: Vec<FieldRef> = vec![Arc::new(Field::new("i", DataType::Int64, true)), Arc::new(Field::new("s", DataType::Utf8View, true))];
        hot.put("data/t/x.parquet", &fields, vec![ints, strings], 1 << 30);

        let schema = Arc::new(Schema::new(fields.iter().map(|f| f.as_ref().clone()).collect::<Vec<Field>>()));
        let held = hot.get("data/t/x.parquet", &schema, true).expect("held");
        let batches: Vec<RecordBatch> = (0..held.rows.len()).map(|i| held.batch(&[0, 1], i).whole(&schema)).collect::<datafusion::error::Result<_>>().unwrap();
        assert_eq!(batches.iter().map(|b| b.num_rows()).collect::<Vec<_>>(), [8192, 8192, 8192, 427]);
        let values: Vec<i64> = batches.iter().flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec()).collect();
        assert_eq!(values, (0..25_003).collect::<Vec<i64>>());
        let texts: Vec<String> = batches.iter().flat_map(|b| b.column(1).as_string_view().iter().map(|s| s.unwrap_or_default().to_string()).collect::<Vec<_>>()).collect();
        assert!(texts.iter().enumerate().all(|(i, s)| *s == format!("s{i}")));
        assert!(held.ranges.get("i").is_some());
        assert!(held.ranges.get("s").is_none());

        // The table's folder holds them; another table whose name starts the same doesn't.
        let held_fields = hot.columns("t", &schema).into_iter().map(|(f, _)| f).collect();
        assert_eq!(names_and_types(held_fields), vec![("i".to_string(), DataType::Int64), ("s".to_string(), DataType::Utf8View)]);
        assert!(hot.columns("t2", &schema).is_empty());
    }

    fn kept(at: usize, of: &Field, asked: bool) -> Kept { Kept { at, of: Arc::new(of.clone()), asked: asked.then(Instant::now), arrays: vec![], bytes: 0 } }

    /// What only the node's own work reads is held within a share of the cache (ADR-101): past it no such column comes in,
    /// though the cache has room, and what a query asked for does. An idle one makes room for its like, and a query's
    /// doesn't; one that a query reads is a query's from then on, and the share has its room again.
    #[test]
    fn what_nobody_waits_for_is_held_within_a_share() {
        let field: FieldRef = Arc::new(Field::new("i", DataType::Int64, true));
        let schema = Arc::new(Schema::new(vec![field.as_ref().clone()]));
        let column = || Column::new(&DataType::Int64, vec![Arc::new(Int64Array::from_iter_values((0..1_000).map(|i| i << 40))) as ArrayRef]);
        let (one, all) = (column().bytes(), 1 << 30);
        let hot = Hot { max: all, own: false, memory: false, state: Mutex::new(State { share: 2 * one, ..Default::default() }), slots: Slots::default() };
        let hold = |file: &str, asked: bool| hot.state.lock().unwrap().hold(file, [(&field, asked.then(Instant::now))].into_iter(), vec![1_000], vec![column()]);
        let own = || { let s = hot.state.lock().unwrap(); (s.used / one, s.own / one) };
        let room = |own: usize| hot.state.lock().unwrap().room(false, one, own, all);
        hold("data/t/q.parquet", true);
        hold("data/t/a.parquet", false);
        assert!(room(one), "the share has room for one more");
        hold("data/t/b.parquet", false);
        assert!(own() == (3, 2) && !room(one) && room(0), "the share is full, the cache isn't");
        // (idle, both a query's column and one of the node's own)
        let Some(old) = Instant::now().checked_sub(IDLE * 2) else { return };
        for (_, c) in hot.state.lock().unwrap().cols.iter_mut().filter(|((f, _), _)| !f.ends_with("b.parquet")) {
            c.read = old;
        }
        assert!(room(one) && own() == (2, 1), "its own idle column made the room");
        assert!(hot.has("data/t/q.parquet") && !hot.has("data/t/a.parquet"));
        hold("data/t/a.parquet", false);
        assert!(hot.get("data/t/a.parquet", &schema, false).is_some() && own() == (3, 2), "read by the node's own work, it stays that");
        assert!(hot.get("data/t/a.parquet", &schema, true).is_some() && own() == (3, 1) && room(one), "asked for by a query, it leaves the share");
        hot.forget(&[("data/t/a.parquet".to_string(), 1), ("data/t/b.parquet".to_string(), 1)]);
        assert_eq!(own(), (1, 0));
        assert!(hot.trim(usize::MAX) >= one && own() == (0, 0));
    }

    /// A column kept as a file is written, of a thousand rows from each of forty files, is cut into batches that name only the
    /// buffers their own strings lie in: a scan copies and drops each batch's list, whatever of it the strings use.
    #[test]
    fn a_kept_batch_names_its_own_strings_buffers() {
        use datafusion::arrow::array::{AsArray, StringViewArray};
        let from = |file: usize| Arc::new((0..1000).map(|i| Some(format!("row {i} of a file of its own, the {file}th"))).collect::<StringViewArray>()) as ArrayRef;
        let files: Vec<ArrayRef> = (0..40).map(from).collect();
        let cut = cut_batches(&files).unwrap();
        let names = |a: &ArrayRef| a.as_string_view().data_buffers().len();
        assert!(names(&files[0]) >= 1 && cut.iter().all(|a| names(a) <= (BATCH / 1000 + 2) * names(&files[0])), "{:?}", cut.iter().map(names).collect::<Vec<_>>());
        let all = |of: &[ArrayRef]| datafusion::arrow::compute::concat(&of.iter().map(|a| a.as_ref()).collect::<Vec<_>>()).unwrap();
        assert_eq!(&all(&cut), &all(&files));
    }

    /// A file being written keeps a table's columns as they are held: past the share of what only the node's own work reads
    /// it keeps on with those queries asked for, and counts the others no more.
    #[test]
    fn a_file_written_past_the_share_keeps_the_columns_queries_read() {
        let schema = Arc::new(Schema::new(vec![Field::new("q", DataType::Int64, true), Field::new("v", DataType::Int64, true)]));
        let numbers = || Arc::new(Int64Array::from_iter_values(0..BATCH as i64)) as ArrayRef; // (64 KB)
        let rows = RecordBatch::try_new(schema.clone(), vec![numbers(), numbers()]).unwrap();
        let hot = Arc::new(Hot { max: 64 << 20, own: true, memory: false, state: Mutex::new(State { share: 100 << 10, ..Default::default() }), slots: Slots::default() });
        let file = |asked: bool| Keeping { hot: hot.clone(), line: None, room: 64 << 20, columns: vec![kept(0, schema.field(0), asked), kept(1, schema.field(1), false)] };
        let mut a = file(true);
        assert!(a.keep(&rows) && a.columns.len() == 2);
        assert!(a.keep(&rows) && a.columns.len() == 1, "one batch of `v` is within the share, two aren't");
        assert!({ let s = hot.state.lock().unwrap(); (s.writing, s.own) } == (128 << 10, 0));
        a.put("data/t/a.parquet", 64 << 20);
        let held: Vec<String> = hot.columns("t", &schema).iter().map(|(f, asked)| format!("{} {}", f.name(), asked.is_some())).collect();
        assert_eq!(held, ["q true"]);
        assert!(!file(false).keep(&rows), "with nothing asked for, it keeps none");
        let s = hot.state.lock().unwrap();
        assert!(s.writing == 0 && s.own == 0);
    }

    /// What the files being written keep counts as the cache's while they are written, a slice of a batch by its own rows:
    /// no more than a quarter of its budget together, and nothing once a file is put or dropped.
    #[test]
    fn the_files_being_written_keep_a_share_of_the_cache() {
        let hot = Arc::new(Hot { max: 64 << 20, own: true, memory: false, state: Default::default(), slots: Slots::default() });
        let schema = Arc::new(Schema::new(vec![Field::new("i", DataType::Int64, true)]));
        let rows = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from_iter_values(0..1 << 20)) as ArrayRef]).unwrap(); // (8 MB)
        let file = || Keeping { hot: hot.clone(), line: None, room: 64 << 20, columns: vec![kept(0, schema.field(0), true)] };
        let written = |k: &mut Keeping| (0..rows.num_rows()).step_by(BATCH).all(|at| k.keep(&rows.slice(at, BATCH)));
        let (mut a, mut b, mut c) = (file(), file(), file());
        assert!(written(&mut a) && written(&mut b));
        assert_eq!(hot.usage().0, 16 << 20, "both files' rows, each once");
        assert!(!c.keep(&rows.slice(0, 1)), "a quarter of the budget is kept already");
        a.put("data/t/a.parquet", 64 << 20);
        assert_eq!(hot.get("data/t/a.parquet", &schema, true).expect("held").rows.iter().sum::<usize>(), rows.num_rows());
        assert!(c.keep(&rows.slice(0, 1)), "its share is the next file's");
        drop((b, c));
        let s = hot.state.lock().unwrap();
        assert!(s.writing == 0 && s.used >= 2 << 20 && s.used < 3 << 20, "the held file alone, two bytes a number: {} and {}", s.writing, s.used);
    }

    /// A column a running scan holds isn't freed by the cache letting go of it, so a take-back leaves it and doesn't count
    /// it (11-07 audit M3: a query's grow was admitted on the bytes of its own table's columns). The other file's column
    /// goes; a batch of the held one that a query still has holds it too, unless it is held narrow: that one is the query's
    /// own; then it goes.
    #[test]
    fn a_take_back_leaves_the_columns_a_query_holds() {
        let column = |t: DataType, from: i64| datafusion::arrow::compute::cast(&(Arc::new(Int64Array::from_iter_values(from..from + 10_000)) as ArrayRef), &t).unwrap();
        for (t, narrow) in [(DataType::Float32, false), (DataType::Int64, true)] {
            let hot = Hot { max: 1 << 30, own: false, memory: false, state: Default::default(), slots: Slots::default() };
            let fields: Vec<FieldRef> = vec![Arc::new(Field::new("i", t.clone(), true))];
            for (file, from) in [("data/t/a.parquet", 0i64), ("data/t/b.parquet", 10_000)] {
                hot.put(file, &fields, vec![vec![column(t.clone(), from)]], 1 << 30);
            }
            let schema = Arc::new(Schema::new(vec![fields[0].as_ref().clone()]));
            let each = hot.usage().0 / 2;
            assert!(each > 0 && narrow == (each < 40_000), "{t}: two bytes a number held narrow, four a float: {each}");
            let held = hot.get("data/t/a.parquet", &schema, true).expect("held"); // (a scan of a, running)
            assert_eq!(hot.trim(usize::MAX), each, "{t}: b's column alone");
            assert_eq!(hot.usage().0, each);
            assert!(hot.get("data/t/a.parquet", &schema, true).is_some(), "{t}: a's stays");
            let batch = held.batch(&[0], 1).whole(&schema).unwrap();
            drop(held);
            assert_eq!(hot.trim(usize::MAX), if narrow { each } else { 0 }, "{t}: a batch of it a query still has");
            assert_eq!(batch.column(0), &column(t, 0).slice(8_192, 1_808));
            drop(batch);
            assert_eq!(hot.trim(usize::MAX), if narrow { 0 } else { each }, "then a's goes too");
            assert_eq!(hot.usage().0, 0);
        }
    }

    /// A file's footer tells about what its columns decode to before any page is: no less than they hold once decoded,
    /// and not wildly more, for numbers, distinct strings and a string of three values (whose dictionary's indices
    /// decode to a 16-byte view each). Only the columns asked for count.
    #[test]
    fn a_footer_tells_about_what_a_files_columns_decode_to() {
        use datafusion::parquet::arrow::ArrowWriter;
        let n = 100_000i64;
        let ints: ArrayRef = Arc::new(Int64Array::from_iter_values(0..n));
        let names: ArrayRef = Arc::new(StringViewArray::from_iter_values((0..n).map(|v| format!("name number {v}"))));
        let flags: ArrayRef = Arc::new(StringViewArray::from_iter_values((0..n).map(|v| ["A", "N", "R"][v as usize % 3])));
        let batch = RecordBatch::try_from_iter(vec![("i", ints), ("name", names), ("flag", flags)]).unwrap();
        let mut body = vec![];
        let mut w = ArrowWriter::try_new(&mut body, batch.schema(), None).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
        use crate::file_formats::Columns;
        let b = crate::file_formats::parquet::PARQUET.open(bytes::Bytes::from(body).into()).unwrap();
        for (c, name) in [(0usize, "i"), (1, "name"), (2, "flag")] {
            let decoded = size(&whole(vec![batch.column(c).clone()]));
            let guess = b.estimate(&[c]);
            assert!(guess >= decoded && guess <= decoded * 3, "{name}: guessed {guess} for {decoded}");
        }
        let one = b.estimate(&[0]);
        let all = b.estimate(&[0, 1, 2]);
        assert!(all > one * 3, "the columns asked for: {one} of {all}");
    }

    /// A file's columns read one at a time come out as if read together: every column in the same batches, its system
    /// columns from its lineage, a column it lacks null, its deleted rows left out (at the edges of batches too). One
    /// that doesn't fit isn't read.
    #[test]
    fn a_files_columns_read_one_at_a_time_line_up() {
        use datafusion::parquet::{arrow::ArrowWriter, file::properties::WriterProperties};
        let n = 20_000i64;
        let ints: ArrayRef = Arc::new(Int64Array::from_iter_values(0..n));
        let texts: ArrayRef = Arc::new(StringViewArray::from_iter_values((0..n).map(|v| format!("s{v}"))));
        let batch = RecordBatch::try_from_iter(vec![("i", ints), ("s", texts)]).unwrap();
        let mut body = vec![];
        let small = WriterProperties::builder().set_max_row_group_row_count(Some(7_000)).build(); // (batches across its row groups)
        let mut w = ArrowWriter::try_new(&mut body, batch.schema(), Some(small)).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
        let body = bytes::Bytes::from(body);
        let field = |name: &str, t: DataType| Arc::new(Field::new(name, t, true));
        let fields = [field("i", DataType::Int64), field("s", DataType::Utf8View), field("later", DataType::Int32), field(crate::text::ROW_ID, DataType::Int64), field(crate::text::VERSION, DataType::Int64)];
        let lineage = Some(Lineage { first: 100, version: 7, ms: 5 });
        let gone = [0u64, 5, 8_191, 8_192, 19_999];

        let (rows, columns) = read_columns(&crate::file_formats::parquet::PARQUET, body.clone(), &gone, &fields, lineage, |_| true, None).unwrap().unwrap();
        let out: Vec<Vec<ArrayRef>> = columns.iter().map(read).collect();
        let kept: Vec<i64> = (0..n).filter(|i| !gone.contains(&(*i as u64))).collect();
        assert_eq!(rows.iter().sum::<usize>(), kept.len());
        for (f, arrays) in fields.iter().zip(&out) {
            assert_eq!(arrays.iter().map(|a| a.len()).collect::<Vec<_>>(), rows, "{}: the same batches", f.name());
        }
        let values = |c: usize| -> Vec<i64> { out[c].iter().flat_map(|a| a.as_primitive::<Int64Type>().values().to_vec()).collect() };
        assert_eq!(values(0), kept);
        let texts: Vec<String> = out[1].iter().flat_map(|a| a.as_string_view().iter().map(|s| s.unwrap().to_string()).collect::<Vec<_>>()).collect();
        assert_eq!(texts, kept.iter().map(|v| format!("s{v}")).collect::<Vec<_>>());
        assert!(out[2].iter().all(|a| a.null_count() == a.len() && a.data_type() == &DataType::Int32), "a column the file lacks is null");
        assert_eq!(values(3), kept.iter().map(|i| 100 + i).collect::<Vec<_>>(), "row ids from the lineage");
        assert!(values(4).iter().all(|&v| v == 7));
        assert!(columns[0].ranges.is_some());

        let guess = crate::file_formats::Columns::open(&crate::file_formats::parquet::PARQUET, body.clone().into()).unwrap().estimate(&[0, 1]);
        match read_columns(&crate::file_formats::parquet::PARQUET, body, &gone, &fields, lineage, |_| false, None).unwrap() {
            Err(estimate) => assert!(estimate > 0 && estimate <= guess, "{estimate} of {guess}"),
            Ok(_) => panic!("read though it doesn't fit"),
        }
    }

    /// A file's share by byte ranges decoded here (`spmd::deal`'s cut, held under its own name) holds the rows a scan of
    /// those ranges reads from the file: the row groups whose first page starts in them. A file cut in twelve ranges
    /// dealt in turn over three members gives each a third of its row groups, every row once over the three.
    #[tokio::test]
    async fn a_files_share_by_ranges_holds_what_a_read_of_them_reads() -> Result<()> {
        use datafusion::parquet::{arrow::ArrowWriter, file::properties::WriterProperties};
        let n = 30_000i64;
        let batch = RecordBatch::try_from_iter(vec![("i", Arc::new(Int64Array::from_iter_values(0..n)) as ArrayRef)])?;
        let dir = std::env::temp_dir().join(format!("pondra-cut-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir)?;
        let path = dir.join("c.parquet");
        let small = WriterProperties::builder().set_max_row_group_row_count(Some(1_000)).build(); // (thirty row groups)
        let mut w = ArrowWriter::try_new(std::fs::File::create(&path)?, batch.schema(), Some(small))?;
        w.write(&batch)?;
        w.close()?;
        let body = bytes::Bytes::from(std::fs::read(&path)?);
        let size = body.len() as u64;
        let (k, members) = (12u64, 3usize);
        let ranges: Vec<(u64, u64)> = (0..k).map(|i| (i * size / k, (i + 1) * size / k)).collect();
        let fields = [Arc::new(Field::new("i", DataType::Int64, true))];
        let (key, schema) = (path.to_str().unwrap().trim_start_matches('/').to_string(), batch.schema());
        let mut all = vec![];
        for m in 0..members {
            let mine: Vec<(u64, u64)> = ranges.iter().copied().skip(m).step_by(members).collect();
            let (_, out) = read_columns(&crate::file_formats::parquet::PARQUET, body.clone(), &[], &fields, None, |_| true, Some(&mine))?.map_err(|e| anyhow::anyhow!("doesn't fit: {e}"))?;
            let held: Vec<i64> = read(&out[0]).iter().flat_map(|a| a.as_primitive::<Int64Type>().values().to_vec()).collect();
            let file = |bytes| crate::scan::File { key: key.clone(), size, rows: n as u64, partition: vec![], deleted: None, range: None, only: None, bytes: Some(bytes), stats: Arc::new(datafusion::common::Statistics::new_unknown(&schema)), modified: None, format: &crate::file_formats::parquet::PARQUET, groups: vec![], words: vec![] };
            let files = crate::scan::Files { store: datafusion::execution::object_store::ObjectStoreUrl::local_filesystem(), file_schema: schema.clone(), partition: vec![], files: mine.iter().map(|&r| file(r)).collect(), adapter: None, row: None };
            let ctx = datafusion::prelude::SessionContext::new();
            let mut read: Vec<i64> = ctx.read_table(Arc::new(files))?.collect().await?.iter().flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec()).collect();
            read.sort_unstable();
            assert_eq!(held, read, "member {m}: held as read from its ranges");
            assert!((8_000..=12_000).contains(&held.len()), "member {m}: about a third of the rows, {}", held.len());
            all.extend(held);
        }
        all.sort_unstable();
        assert_eq!(all, (0..n).collect::<Vec<_>>(), "every row once over the members");
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// A spread query's member reads its share of a big file by byte ranges (`spmd::deal`'s cut) through the hot columns:
    /// cold from the file's ranges, then, once loaded under the share's own name, from memory, the same rows either way;
    /// every row once over the members.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_members_share_of_a_file_is_read_cold_and_hot_alike() -> Result<()> {
        use datafusion::parquet::{arrow::ArrowWriter, file::properties::WriterProperties};
        let n = 30_000i64;
        let batch = RecordBatch::try_from_iter(vec![("i", Arc::new(Int64Array::from_iter_values(0..n)) as ArrayRef)])?;
        let dir = std::env::temp_dir().join(format!("pondra-cut-lake-{}", uuid::Uuid::new_v4().simple()));
        let path = "data/t/c.parquet";
        std::fs::create_dir_all(dir.join("data/t"))?;
        let small = WriterProperties::builder().set_max_row_group_row_count(Some(1_000)).build(); // (thirty row groups)
        let mut w = ArrowWriter::try_new(std::fs::File::create(dir.join(path))?, batch.schema(), Some(small))?;
        w.write(&batch)?;
        w.close()?;
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let file = DataFile { path: path.into(), rows: n as u64, bytes: std::fs::metadata(dir.join(path))?.len(), ..Default::default() };
        let size = file.bytes;
        let (k, members) = (12u64, 3usize);
        let ranges: Vec<(u64, u64)> = (0..k).map(|i| (i * size / k, (i + 1) * size / k)).collect();
        let schema = batch.schema();
        let mut all = vec![];
        for m in 0..members {
            let mine: Vec<(u64, u64)> = ranges.iter().copied().skip(m).step_by(members).collect();
            let cuts = Arc::new(crate::scan::Ranges { by: [(path.to_string(), mine.clone())].into(), read: Default::default() });
            let read = || async {
                let table = HotFiles { lake: lake.arc(), files: vec![file.clone()], schema: schema.clone(), meta: TableMeta::default(), known: Default::default(), cuts: Some(cuts.clone()), log: vec![] };
                let ctx = lake.session();
                let mut rows: Vec<i64> = ctx.read_table(Arc::new(table))?.collect().await?.iter().flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec()).collect();
                rows.sort_unstable();
                anyhow::Ok(rows)
            };
            let cold = read().await?;
            assert!((8_000..=12_000).contains(&cold.len()), "member {m}: about a third of the rows, {}", cold.len());
            assert_eq!(read().await?, cold, "member {m}: read again (the share loads after it)");
            let key = cut_key(&file, &mine);
            let mut waited = 0;
            while of(&lake).get(&key, &schema, true).is_none() {
                assert!(waited < 200, "member {m}: its share loaded under {key}");
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                waited += 1;
            }
            assert!(of(&lake).get(path, &schema, true).is_none(), "member {m}: not the whole file");
            assert_eq!(read().await?, cold, "member {m}: from memory as from the file");
            all.extend(cold);
        }
        all.sort_unstable();
        assert_eq!(all, (0..n).collect::<Vec<_>>(), "every row once over the members");
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// A load that ends while a statement is planned (one an earlier query started) leaves its scans of the file alike: the
    /// statement's first scan read it from the file, so every one does (`Seen`); the next statement reads it from memory.
    #[tokio::test]
    async fn a_statements_scans_of_a_file_read_it_alike_while_it_loads() -> Result<()> {
        use datafusion::physical_plan::displayable;
        use datafusion::parquet::arrow::ArrowWriter;
        let batch = RecordBatch::try_from_iter(vec![("i", Arc::new(Int64Array::from_iter_values(0..1_000)) as ArrayRef)])?;
        let dir = std::env::temp_dir().join(format!("pondra-seen-lake-{}", uuid::Uuid::new_v4().simple()));
        let path = "data/t/a.parquet";
        std::fs::create_dir_all(dir.join("data/t"))?;
        let mut w = ArrowWriter::try_new(std::fs::File::create(dir.join(path))?, batch.schema(), None)?;
        w.write(&batch)?;
        w.close()?;
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let file = DataFile { path: path.into(), rows: 1_000, bytes: std::fs::metadata(dir.join(path))?.len(), ..Default::default() };
        let schema = batch.schema();
        let table = || Arc::new(HotFiles { lake: lake.arc(), files: vec![file.clone()], schema: schema.clone(), meta: TableMeta::default(), known: Default::default(), cuts: None, log: vec![] });
        let statement = || {
            let ctx = lake.session();
            Seen::onto(&ctx, true);
            ctx
        };
        let scan = |ctx: datafusion::prelude::SessionContext| {
            let table = table();
            async move { anyhow::Ok(displayable(ctx.read_table(table)?.create_physical_plan().await?.as_ref()).indent(true).to_string()) }
        };
        scan(lake.session()).await?; // (its first read notes it)
        let earlier = lake.session().read_table(table())?.create_physical_plan().await?; // (its second starts its load, which waits for this plan)
        let ctx = statement();
        let first = scan(ctx.clone()).await?;
        drop(earlier);
        let mut waited = 0;
        while of(&lake).get(path, &schema, true).is_none() {
            assert!(waited < 200, "the file loaded once the earlier query was over");
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            waited += 1;
        }
        assert_eq!(scan(ctx).await?, first, "the statement's second scan read it as its first did, from the file");
        assert_ne!(scan(statement()).await?, first, "the next statement reads it from memory");
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    #[test]
    fn whole_holds_a_repeated_batch_once() {
        // Two batches of one value (7) and one counting up: the two sevens hold the same bytes, so one copy.
        let sevens = || Arc::new(Int64Array::from(vec![7i64; 8192])) as ArrayRef;
        let counting = Arc::new(Int64Array::from((0..8192i64).collect::<Vec<_>>())) as ArrayRef;
        let inputs: Vec<ArrayRef> = vec![sevens(), sevens(), counting];
        let out = whole(inputs.clone());
        let values = |a: &ArrayRef| a.as_primitive::<Int64Type>().values().to_vec();
        assert!(out.iter().zip(&inputs).all(|(a, b)| values(a) == values(b)));
        let ptr = |a: &ArrayRef| a.to_data().buffers()[0].as_ptr();
        assert_eq!(ptr(&out[0]), ptr(&out[1]));
        assert_ne!(ptr(&out[0]), ptr(&out[2]));
        // Two buffers of 65,536 bytes, where the inputs hold three.
        assert_eq!(size(&out), 131072);
        assert!(size(&out) < size(&inputs));

        // Two columns of 8,192 empty strings: their views are all zero, so they share one buffer.
        let empties = || Arc::new(StringViewArray::from_iter_values(std::iter::repeat("").take(8192))) as ArrayRef;
        let out = whole(vec![empties(), empties()]);
        assert_eq!(ptr(&out[0]), ptr(&out[1]));
        assert!(out.iter().all(|a| a.len() == 8192 && a.as_string_view().iter().all(|s| s == Some(""))));
    }

    /// What a statement's statistics count from the sizes a column kept as it was held is what walking the listed
    /// batches' buffers counts, each once: for every partition and for all, nulls too.
    #[test]
    fn statistics_count_from_the_held_sizes_what_the_listed_batches_hold() {
        let strings: ArrayRef = Arc::new(StringViewArray::from_iter_values((0..3000).map(|i| format!("a string of row {i:04}"))));
        let ints: ArrayRef = Arc::new(Int64Array::from_iter((0..3000).map(|i| (i % 7 != 0).then_some(i))));
        let cut = |a: &ArrayRef, from: usize, n: usize| (0..n).map(|b| a.slice(from + b * 500, 500)).collect::<Vec<_>>();
        let file = |from: usize, n: usize| {
            let columns = [&ints, &strings].map(|a| Arc::new(Column::new(a.data_type(), cut(a, from, n))));
            Held { columns: columns.into(), rows: Arc::new(vec![500; n]), ranges: Default::default() }
        };
        let files = vec![file(0, 3), file(1500, 3)];
        assert_eq!(*files[0].columns[0].arrays[0].data_type(), DataType::UInt16, "the numbers are held narrow, and counted as a query reads them");
        let as_read = [0, 1500].map(|from| [&ints, &strings].map(|a| whole(cut(a, from, 3))));
        let schema = Arc::new(Schema::new(vec![Field::new("i", DataType::Int64, true), Field::new("s", DataType::Utf8View, false)]));
        let source = HotSource::new(schema, files.clone(), 4, Default::default(), Default::default());
        let all: Vec<(u32, u32)> = source.parts.iter().flatten().copied().collect();
        for (partition, list) in source.parts.iter().enumerate().map(|(i, l)| (Some(i), l.clone())).chain([(None, all)]) {
            let (mut seen, mut bytes, mut nulls) = (HashSet::new(), 0, 0);
            for &(f, b) in &list {
                for c in &as_read[f as usize] {
                    buffers(&c[b as usize].to_data(), &mut |buffer| {
                        if seen.insert(buffer.data_ptr().as_ptr() as usize) {
                            bytes += buffer.capacity();
                        }
                    });
                }
                nulls += as_read[f as usize][0][b as usize].null_count();
            }
            let s = source.partition_statistics(partition).unwrap();
            assert_eq!(s.total_byte_size, Precision::Exact(bytes), "{partition:?}");
            assert_eq!(s.column_statistics[0].null_count, Precision::Exact(nulls), "{partition:?}");
            assert_eq!(s.num_rows, Precision::Exact(list.len() * 500), "{partition:?}");
        }
    }

    #[test]
    fn a_sources_bytes_count_the_strings_its_batches_share_once() {
        // Four batches of 1,000 strings of 20 bytes, their views pointing into the same pages (as the Parquet reader's do).
        let all: ArrayRef = Arc::new(StringViewArray::from_iter_values((0..4000).map(|i| format!("a string of row {i:04}"))));
        let column = Column::new(all.data_type(), (0..4).map(|b| all.slice(b * 1000, 1000)).collect());
        let arrays = column.arrays.clone();
        let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8View, false)]));
        let held = Held { columns: vec![Arc::new(column)], rows: Arc::new(vec![1000; 4]), ranges: Default::default() };
        let source = HotSource::new(schema, vec![held], 2, Default::default(), Default::default());
        // Each batch's views and the pages once: what the arrays hold, not the pages once for each batch.
        assert_eq!(source.partition_statistics(None).unwrap().total_byte_size, Precision::Exact(size(&arrays)));
        assert!(size(&arrays) < arrays.iter().map(|a| a.get_array_memory_size()).sum::<usize>() / 2);
    }

    #[test]
    fn whole_keeps_apart_buffers_that_differ_after_their_first_bytes() {
        // Same length and same first 16 bytes, but the last value differs, so they are not one repeated piece.
        let sevens = vec![7i64; 8192];
        let mut last_differs = sevens.clone();
        *last_differs.last_mut().unwrap() = 8;
        let inputs: Vec<ArrayRef> = vec![Arc::new(Int64Array::from(sevens.clone())) as ArrayRef, Arc::new(Int64Array::from(last_differs.clone())) as ArrayRef];
        let out = whole(inputs);
        let values = |a: &ArrayRef| a.as_primitive::<Int64Type>().values().to_vec();
        assert_eq!(values(&out[0]), sevens);
        assert_eq!(values(&out[1]), last_differs);
        let ptr = |a: &ArrayRef| a.to_data().buffers()[0].as_ptr();
        assert_ne!(ptr(&out[0]), ptr(&out[1]));
    }

    #[test]
    fn a_source_reads_its_batches_in_the_order_they_are_dealt() {
        // Two files, of 3 and 2 batches (4, 4, 2 and 3, 5 rows), with an Int64 column counting up through them.
        let schema = Arc::new(Schema::new(vec![Field::new("i", DataType::Int64, false)]));
        let file = |from: i64, sizes: &[usize]| {
            let mut at = from;
            let arrays: Vec<ArrayRef> = sizes
                .iter()
                .map(|&n| {
                    let array: ArrayRef = Arc::new(Int64Array::from_iter_values(at..at + n as i64));
                    at += n as i64;
                    array
                })
                .collect();
            Held { columns: vec![Arc::new(Column::new(&DataType::Int64, arrays))], rows: Arc::new(sizes.to_vec()), ranges: Default::default() }
        };
        let files = vec![file(0, &[4, 4, 2]), file(10, &[3, 5])];
        // Batch i goes to partition i % 2 in turn: file 0's batches 0 and 2 and file 1's batch 1, then file 0's 1 and file 1's 0.
        assert_eq!(deal(&files, 2), vec![vec![(0, 0), (0, 2), (1, 1)], vec![(0, 1), (1, 0)]]);

        let source = HotSource::new(schema, files, 2, Default::default(), Default::default());
        let rows = |source: &dyn DataSource, p: usize| -> Vec<i64> {
            let stream = source.open(p, Arc::new(datafusion::execution::TaskContext::default())).unwrap();
            let batches = futures::executor::block_on(datafusion::physical_plan::common::collect(stream)).unwrap();
            batches.iter().flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec()).collect()
        };
        assert_eq!(rows(&source, 0), [0, 1, 2, 3, 8, 9, 13, 14, 15, 16, 17]);
        assert_eq!(rows(&source, 1), [4, 5, 6, 7, 10, 11, 12]);

        // A fetch of 5 ends in the middle of the second batch read (its first row only).
        let limited = source.with_fetch(Some(5)).unwrap();
        assert_eq!(rows(limited.as_ref(), 0), [0, 1, 2, 3, 8]);

        assert_eq!(source.partition_statistics(None).unwrap().num_rows, Precision::Exact(18));
        assert_eq!(source.partition_statistics(Some(1)).unwrap().num_rows, Precision::Exact(7));
    }

    /// A top-N reads a held column's batches best first where the column keeps no ranges, too: floats and text by their first
    /// and last rows. Rows that lie from the least up were each a new best to `ORDER BY v DESC LIMIT 10`: 1 M rows took
    /// 95-130 ms and 0.4-0.5 CPU-s, where a column in no order took 4 ms.
    #[test]
    fn a_top_n_reads_floats_and_text_best_first() {
        use datafusion::arrow::array::{BooleanArray, Float64Array, StringViewArray};
        use datafusion::arrow::compute::SortOptions;
        use datafusion::physical_expr::{expressions::col, PhysicalSortExpr, ScalarFunctionExpr};
        // Three batches of three rows, the least first, and one of NULLs between them.
        let float = |v: [Option<f64>; 3]| Arc::new(Float64Array::from(v.to_vec())) as ArrayRef;
        let floats = vec![float([Some(1.0), None, Some(1.5)]), float([None; 3]), float([Some(2.0), Some(9.0), None]), float([Some(3.0), Some(3.5), Some(f64::NAN)])];
        let text = |v: [Option<&str>; 3]| Arc::new(StringViewArray::from(v.to_vec())) as ArrayRef;
        let texts = vec![text([Some("a"), None, Some("b")]), text([None; 3]), text([Some("c"), Some("z"), None]), text([Some("d"), None, Some("a text of more than twelve bytes")])];
        let flags = vec![Arc::new(BooleanArray::from(vec![true, false, true])) as ArrayRef; 4];
        // (a batch's first and last rows say: 9.0 and "z" lie within theirs, so these go by 2.0 and "c")
        for (name, arrays, up, down) in [("floats", floats, [0, 2, 3, 1], [3, 2, 0, 1]), ("text", texts, [0, 3, 2, 1], [3, 2, 0, 1])] {
            let of = arrays[0].data_type().clone();
            let schema = Arc::new(Schema::new(vec![Field::new("f", DataType::Boolean, false), Field::new("v", of.clone(), true)]));
            let columns = vec![Arc::new(Column::new(&DataType::Boolean, flags.clone())), Arc::new(Column::new(&of, arrays))];
            let held = Held { columns, rows: Arc::new(vec![3; 4]), ranges: Default::default() };
            let source = HotSource::new(schema.clone(), vec![held], 1, Default::default(), Default::default());
            let read = |column: &str, descending: bool| {
                let order = PhysicalSortExpr { expr: col(column, &schema).unwrap(), options: SortOptions { descending, nulls_first: descending } };
                match source.try_pushdown_sort(&[order]).unwrap() {
                    datafusion::physical_plan::SortOrderPushdownResult::Inexact { inner } => Some(inner.downcast_ref::<HotSource>().unwrap().parts[0].iter().map(|&(_, batch)| batch).collect::<Vec<_>>()),
                    _ => None,
                }
            };
            assert_eq!(read("v", false), Some(up.to_vec()), "{name}, the least first");
            assert_eq!(read("v", true), Some(down.to_vec()), "{name}, the greatest first");
            assert_eq!(read("f", true), None, "a type no batches are put in order by stays as it is");
        }
        // SQL orders a float by its key: the column under it says what is read first. Text and a key of anything else stay as asked.
        let schema = Schema::new(vec![Field::new("v", DataType::Float64, true), Field::new("t", DataType::Utf8View, true)]);
        let key = Arc::new(crate::order_keys::function());
        let keyed = |name: &str| PhysicalSortExpr {
            expr: Arc::new(ScalarFunctionExpr::try_new(key.clone(), vec![col(name, &schema).unwrap()], &schema, Default::default()).unwrap()),
            options: SortOptions { descending: true, nulls_first: true },
        };
        assert_eq!(by_column(&keyed("v"), &schema).to_string(), "v@0 DESC");
        for other in [keyed("t"), PhysicalSortExpr { expr: col("t", &schema).unwrap(), options: SortOptions::default() }] {
            assert_eq!(by_column(&other, &schema), other);
        }
    }

    #[test]
    fn a_static_predicate_is_built_once_for_every_partition() {
        use datafusion::logical_expr::Operator;
        use datafusion::physical_expr::expressions::{binary, col, lit};
        // Two files of two batches of four rows (0..16 in all, in order), each with the column's ranges as a scan holds them.
        let schema = Arc::new(Schema::new(vec![Field::new("i", DataType::Int64, false)]));
        let file = |from: i64| {
            let arrays: Vec<ArrayRef> = (0..2i64).map(|b| Arc::new(Int64Array::from_iter_values(from + 4 * b..from + 4 * b + 4)) as ArrayRef).collect();
            let ranges_of = HashMap::from([("i".to_string(), crate::scan::bounds(&arrays).expect("a range for i"))]);
            Held { columns: vec![Arc::new(Column::new(&DataType::Int64, arrays))], rows: Arc::new(vec![4, 4]), ranges: Arc::new(ranges_of) }
        };
        let files = vec![file(0), file(8)];
        // Batches 0 and 2 go to partition 0 (0..4 and 8..12), batches 1 and 3 to partition 1 (4..8 and 12..16).
        assert_eq!(deal(&files, 2), vec![vec![(0, 0), (1, 0)], vec![(0, 1), (1, 1)]]);

        let metrics: Arc<crate::metrics::Metrics> = Default::default(); // (its node's counters)
        let source = HotSource::new(schema.clone(), files, 2, Default::default(), metrics.clone());
        // The filter `i >= 12`, pushed into the source: a static predicate on a column with ranges, so it takes it.
        let filter = binary(col("i", &schema).unwrap(), Operator::GtEq, lit(12i64), &schema).unwrap();
        let pushed = source.try_pushdown_filters(vec![filter], &datafusion::common::config::ConfigOptions::default()).unwrap();
        let updated = pushed.updated_node.expect("the source takes the filter");
        let filtered = updated.downcast_ref::<HotSource>().expect("a hot source");
        assert!(filtered.pruning.get().is_none()); // (nothing is built until a partition is read)

        let rows = |source: &dyn DataSource, p: usize| -> Vec<i64> {
            let stream = source.open(p, Arc::new(datafusion::execution::TaskContext::default())).unwrap();
            let batches = futures::executor::block_on(datafusion::physical_plan::common::collect(stream)).unwrap();
            batches.iter().flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec()).collect()
        };
        assert_eq!(rows(filtered, 0), Vec::<i64>::new()); // (0..4 and 8..12 are below 12: both skipped)
        assert_eq!(rows(filtered, 1), [12, 13, 14, 15]); // (4..8 is skipped; 12..16 is kept whole, as no filter above it runs here)
        assert!(matches!(filtered.pruning.get(), Some(Some(_)))); // (built by the first partition read, and the second shares it)
        assert_eq!(metrics.hot_skipped.load(std::sync::atomic::Ordering::Relaxed), 3, "the three batches skipped, counted on the source's node");
        let given = filtered.metrics().clone_inner().output_rows();
        assert_eq!(given, Some(4), "the rows its partitions gave, past the skipped batches (`output_rows`, as EXPLAIN ANALYZE shows it)");
    }

    /// A join's keys skip the batches of a hot column held in their order, as Parquet's row groups do: the source shows
    /// the join's dynamic filter on such a column (`HotSource::shows`), so the join fills it, and the batches its range
    /// rules out are skipped. Hidden, the filter stayed empty and every batch was read (TPC-DS q72's inventory, held in
    /// date order: 44.4 M rows a member, where Parquet read 8.4 M). A column whose every batch spans its whole range is
    /// not shown: its batches can't be ruled out, and the join builds no filter for it.
    #[tokio::test]
    async fn a_joins_keys_skip_the_batches_of_a_column_held_in_order() -> Result<()> {
        use datafusion::datasource::MemTable;
        // Sixty-four batches of a thousand keys: in order (0..1000, 1000..2000, ...), or each batch's keys spread over all
        // 64,000 (the same keys, dealt by a stride).
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let held = |key: &dyn Fn(i64) -> i64| {
            let arrays: Vec<ArrayRef> = (0..64i64).map(|b| Arc::new(Int64Array::from_iter_values((b * 1000..b * 1000 + 1000).map(key))) as ArrayRef).collect();
            let ranges_of = HashMap::from([("k".to_string(), crate::scan::bounds(&arrays).expect("a range for k"))]);
            vec![Held { columns: vec![Arc::new(Column::new(&DataType::Int64, arrays))], rows: Arc::new(vec![1000; 64]), ranges: Arc::new(ranges_of) }]
        };
        let small = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from_iter_values(5000..5010))])?;
        for (name, files, skipped) in [("in order", held(&|k| k), true), ("spread", held(&|k| k * 7919 % 64_000), false)] {
            let metrics: Arc<crate::metrics::Metrics> = Default::default();
            let ctx = datafusion::prelude::SessionContext::new();
            ctx.register_table("big", Arc::new(Table(HotSource::new(schema.clone(), files, 2, Default::default(), metrics.clone()))))?;
            ctx.register_table("small", Arc::new(MemTable::try_new(schema.clone(), vec![vec![small.clone()]])?))?;
            let n = ctx.sql("SELECT count(*) AS n FROM big JOIN small USING (k)").await?.collect().await?;
            assert_eq!(n[0].column(0).as_primitive::<Int64Type>().value(0), 10, "{name}: the join's ten keys");
            let skips = metrics.hot_skipped.load(std::sync::atomic::Ordering::Relaxed);
            match skipped {
                true => assert_eq!(skips, 63, "{name}: every batch but the one holding 5000..5010 skipped"),
                false => assert_eq!(skips, 0, "{name}: no batch to skip"),
            }
        }
        Ok(())
    }

    #[test]
    fn gated_holds_a_scans_loads_until_the_last_copy_of_its_plan_goes() {
        use datafusion::datasource::physical_plan::ParquetSource;
        use datafusion::execution::object_store::ObjectStoreUrl;
        use datafusion::physical_plan::displayable;
        use tokio::sync::oneshot::error::TryRecvError;
        let schema = Arc::new(Schema::new(vec![Field::new("i", DataType::Int64, false)]));
        let groups = vec![
            FileGroup::new(vec![datafusion::datasource::listing::PartitionedFile::new("a.parquet", 10), datafusion::datasource::listing::PartitionedFile::new("b.parquet", 10)]),
            FileGroup::new(vec![datafusion::datasource::listing::PartitionedFile::new("c.parquet", 10)]),
        ];
        let config = FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(ParquetSource::new(schema))).with_file_groups(groups).build();
        let plan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(config);
        let (go, mut wait) = tokio::sync::oneshot::channel::<()>();
        let gate = Arc::new(Gate::new(go));
        let tagged = gated(plan.clone(), &gate).unwrap();
        drop(gate);

        // Every file of every group holds the gate, and the plan reads as it did (no node added, the same files).
        let scan = tagged.downcast_ref::<DataSourceExec>().expect("a file scan");
        let config = scan.data_source().downcast_ref::<FileScanConfig>().expect("its config");
        let files: Vec<bool> = config.file_groups.iter().flat_map(|g| g.iter().map(|f| f.extension::<Arc<Gate>>().is_some())).collect();
        assert_eq!(files, [true, true, true]);
        assert_eq!(displayable(tagged.as_ref()).indent(false).to_string(), displayable(plan.as_ref()).indent(false).to_string());

        // The loads wait while either copy of the plan is held, and go once the last one is dropped.
        assert!(matches!(wait.try_recv(), Err(TryRecvError::Empty)));
        drop(plan);
        assert!(matches!(wait.try_recv(), Err(TryRecvError::Empty)));
        drop(tagged);
        assert!(matches!(wait.try_recv(), Err(TryRecvError::Closed)));

        // A plan kept past its query (a spread member's job) lets its loads go when told, though still held.
        let groups = vec![FileGroup::new(vec![datafusion::datasource::listing::PartitionedFile::new("a.parquet", 10)])];
        let config = FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(ParquetSource::new(Arc::new(Schema::new(vec![Field::new("i", DataType::Int64, false)]))))).with_file_groups(groups).build();
        let (go, mut wait) = tokio::sync::oneshot::channel::<()>();
        let gate = Arc::new(Gate::new(go));
        let kept = gated(DataSourceExec::from_data_source(config), &gate).unwrap();
        drop(gate);
        assert!(matches!(wait.try_recv(), Err(TryRecvError::Empty)));
        open_gates(&kept);
        assert!(matches!(wait.try_recv(), Err(TryRecvError::Closed)), "let go with the plan still held");
        drop(kept);
    }

    /// A lake reads the machine of the node that opened it, not the process's (step 2's gate, and the sim's members):
    /// of two nodes in one process on machines of 2 and 8 GB, each lake's hot columns may take half its own machine's.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_lake_is_sized_by_its_own_nodes_machine() -> anyhow::Result<()> {
        struct Sized(usize);
        impl crate::machine::Machine for Sized {
            fn ram(&self) -> Option<usize> { Some(self.0) }
            fn resident(&self) -> Option<usize> { None }
            fn cores(&self) -> usize { 2 }
            fn space(&self, _: &std::path::Path) -> Option<(u64, u64)> { None }
        }
        if crate::env::parse::<f64>("PONDRA_HOT_GB").is_some() {
            return Ok(()); // (a budget the user gave is the hot columns' whatever the machine)
        }
        let mut sized = vec![];
        for ram in [2usize << 30, 8 << 30] {
            let dir = std::env::temp_dir().join(format!("pondra-machine-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir_all(&dir)?;
            let node = crate::node_state::NodeState::on(crate::lifecycle::unhosted(), std::sync::Arc::new(Sized(ram)));
            let lake = crate::store::Lake::open(dir.to_str().expect("a path"), true, false, node).await?;
            sized.push(of(&lake).usage().1);
            drop(lake);
            let _ = std::fs::remove_dir_all(&dir);
        }
        assert_eq!(sized, [1 << 30, 4 << 30], "half of each node's own machine");
        Ok(())
    }
}

#[cfg(test)]
mod piece_tests {
    use super::*;
    use datafusion::arrow::array::{Date32Array, Decimal128Array, StringArray};
    use datafusion::arrow::compute::concat;

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("n", DataType::Int64, true),
            Field::new("d", DataType::Decimal128(10, 2), true),
            Field::new("day", DataType::Date32, true),
            Field::new("s", DataType::Utf8, true),
            Field::new("gone", DataType::Int64, true),
        ]))
    }

    /// Three rows from `from`, with a NULL in the middle and at the end of the numbers, the decimal and the dates.
    fn rows(s: &SchemaRef, from: i64) -> RecordBatch {
        RecordBatch::try_new(
            s.clone(),
            vec![
                Arc::new(Int64Array::from(vec![Some(from), None, Some(from + 2)])),
                Arc::new(Decimal128Array::from(vec![Some(from as i128 * 100 + 25), Some(-5), None]).with_precision_and_scale(10, 2).unwrap()),
                Arc::new(Date32Array::from(vec![Some(19_000 + from as i32), Some(19_000), None])),
                Arc::new(StringArray::from(vec![Some("a"), None, Some("c")])),
                Arc::new(Int64Array::from(vec![None::<i64>, None, None])),
            ],
        )
        .unwrap()
    }

    /// A held column's batches, as a scan reads them.
    fn held_arrays(c: &Column) -> ArrayRef {
        let parts: Vec<ArrayRef> = (0..c.arrays.len()).map(|i| c.cell(i).read(None).unwrap()).collect();
        concat(&parts.iter().map(|a| a.as_ref()).collect::<Vec<_>>()).unwrap()
    }

    #[test]
    fn a_piece_reads_back_its_rows_in_the_columns_asked_and_says_its_ends() {
        let s = schema();
        let batches = [rows(&s, 0), rows(&s, 10)];
        let piece = Piece::of(&s, &batches).unwrap();
        assert_eq!(piece.rows(), 6);
        assert_eq!(*piece.held.rows, vec![6], "one batch of six rows");
        for (i, f) in s.fields().iter().enumerate() {
            let want: Vec<ArrayRef> = batches.iter().map(|b| b.column(i).clone()).collect();
            let want = concat(&want.iter().map(|a| a.as_ref()).collect::<Vec<_>>()).unwrap();
            assert_eq!(held_arrays(&piece.held.columns[i]).to_data(), want.to_data(), "column {}", f.name());
        }
        let only_s: SchemaRef = Arc::new(Schema::new(vec![s.field(3).clone()]));
        let held = piece.read(&only_s).unwrap();
        assert_eq!(held.columns.len(), 1, "the column asked, alone");
        assert_eq!(held_arrays(&held.columns[0]).to_data(), concat(&[batches[0].column(3).as_ref(), batches[1].column(3).as_ref()]).unwrap().to_data());
        let none = piece.read(&Arc::new(Schema::empty())).unwrap();
        assert!(none.columns.is_empty() && *none.rows == vec![6], "a scan of no columns reads the rows alone");
        assert_eq!(piece.ends.get("n"), Some(&(ScalarValue::Int64(Some(0)), ScalarValue::Int64(Some(12)))));
        assert_eq!(piece.ends.get("day"), Some(&(ScalarValue::Date32(Some(19_000)), ScalarValue::Date32(Some(19_010)))));
        assert_eq!(piece.ends.get("d"), Some(&(ScalarValue::Decimal128(Some(-5), 10, 2), ScalarValue::Decimal128(Some(1025), 10, 2))));
        assert!(piece.ends.get("s").is_none(), "strings are not measured");
        assert!(piece.ends.get("gone").is_none(), "a column that is NULL throughout has none");
    }

    #[test]
    fn the_planners_ranges_are_widened_by_the_pieces_and_claim_none_where_the_files_know_none() {
        let s = schema();
        let piece = Piece::of(&s, &[rows(&s, 0), rows(&s, 10)]).unwrap();
        let known: Arc<HashMap<String, Known>> = Arc::new(HashMap::from([
            ("n".to_string(), Known { range: Some((ScalarValue::Int64(Some(-5)), ScalarValue::Int64(Some(3)))), distinct: Some(4) }),
            ("gone".to_string(), Known { range: None, distinct: Some(1) }),
        ]));
        let with_files = widened(&known, std::slice::from_ref(&piece), true);
        assert_eq!(with_files["n"].range, Some((ScalarValue::Int64(Some(-5)), ScalarValue::Int64(Some(12)))), "the union of the files' and the piece's");
        assert_eq!(with_files["n"].distinct, Some(4), "distinct stays");
        assert!(with_files["day"].range.is_none(), "no range of the files: none claimed");
        let alone = widened(&known, std::slice::from_ref(&piece), false);
        assert_eq!(alone["n"].range, Some((ScalarValue::Int64(Some(0)), ScalarValue::Int64(Some(12)))), "without files, the piece's own");
        assert!(Arc::ptr_eq(&widened(&known, &[], true), &known), "no piece: the files' as they are");
    }
}
