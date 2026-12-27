//! Tiering, compaction and retention.
//! Each round folds a table's log tail into new Parquet files (keyed tables: one row per key per
//! file, the newest file winning), and commits the new file list and the new `tiered` mark in ONE
//! catalog write, so a crash never loses or doubles rows (an uncommitted Parquet file is just an
//! unreferenced object). Then, separately, `maintain` keeps the file count down: small append
//! files are merged 8 at a time, and keyed tables are compacted into one file once 8 pile up.
use pondra_base::sorts::Sorts;
use crate::query::{latest_sql, raw};
use crate::by_key::{parted, OutOfOrder, Parting};
use datafusion::prelude::{DataFrame, SessionContext};
use crate::answer::schema;
use crate::store::*;
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use datafusion::arrow::array::Array;
use datafusion::arrow::datatypes::FieldRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use std::sync::Arc;
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::basic::{Compression, ZstdLevel};
use datafusion::parquet::file::properties::WriterProperties;
use futures::{stream::{BoxStream, Fuse}, StreamExt, TryStreamExt};
use std::collections::BTreeMap;

pub(crate) mod reindex;

pub use crate::log::{backlog, waiting};

/// What the last `LogPass::waiting` pass found, so the next reads only the log after it: an idle table keeps an old mark
/// (`expire`), and reading the log from the least mark every round read every segment kept since (65,000 records
/// every 5 s on an idle lake of 20,000 tables: step 5, piece 10f-2).
#[derive(Default)]
pub struct LogPass {
    through: Option<u64>,                          // the segments counted, up to here
    marks: std::collections::HashMap<String, u64>, // the tables with no rows to tier after their mark through there, at that mark
    held: BTreeMap<String, u64>,                   // tables with rows the briefs didn't know yet, at their entry's mark (`expire_with`)
}

impl LogPass {
    /// `waiting` for the tables as `briefs` know them, up to segment `upto`. A table with none through the last pass,
    /// at a mark no later than its own now, has none there still: the pass reads from where the last left off, and
    /// from the least mark of the others (one new, or with rows, or whose mark went back: undropped).
    pub async fn waiting(&mut self, lake: &Lake, briefs: &Tables, upto: u64) -> Result<BTreeMap<String, u64>> {
        self.held.retain(|n, _| !briefs.contains_key(n));
        let quiet = |n: &str, b: &Brief| self.marks.get(n).is_some_and(|m| *m <= b.tiered);
        let from = briefs.iter().filter(|(n, b)| !quiet(n, b)).map(|(_, b)| b.tiered).chain(self.held.values().copied())
            .fold(self.through.unwrap_or(u64::MAX).min(upto), u64::min);
        let rows = waiting(lake, from, Some(upto), |t| briefs.get(t).map(|b| b.tiered)).await?;
        self.marks.retain(|n, _| briefs.contains_key(n) && !rows.contains_key(n));
        for (name, b) in briefs.iter().filter(|(n, _)| !rows.contains_key(*n)) {
            match self.marks.get_mut(name) {
                Some(m) => *m = b.tiered,
                None => _ = self.marks.insert(name.clone(), b.tiered),
            }
        }
        self.through = Some(upto);
        lake.backlog.passed(upto, rows.iter().filter(|(t, _)| briefs.contains_key(*t)).map(|(_, rows)| rows).sum());
        Ok(rows)
    }

    /// Tables with rows that the briefs of the pass didn't know, at their entries' marks: the next passes read from
    /// there until the briefs know them (`expire_with` holds the log's floor at them meanwhile).
    pub fn hold(&mut self, held: BTreeMap<String, u64>) {
        self.held = held;
    }
}

/// Rows a fold takes of a table's log at most: its memory is bounded, and its caller repeats.
const FOLD_ROWS: u64 = 4_000_000;

/// The log's bytes (Arrow IPC, compressed) worth a file of their own: a fold of fewer is one node's, one file. Shared out over
/// the nodes whatever its size, a few thousand rows a round were a tiny file a node, each a write to the bucket and one more
/// to merge. (Rows that compress to almost nothing are one node's too, `FOLD_ROWS` of them at most: about a second's work.)
const FOLD_EACH: u64 = 8 << 20;

/// The folds of one table a node runs at once, half its cores: a fold is one core's work, about a million rows a second, and a
/// load on eight cores sends more, so its writers stood still for the folds once `--backlog` rows waited. Of a table whose folds
/// hold a slice of their rows (`as_they_lie`); another's hold them all, and go one at a time.
fn folds_at_once(lake: &Lake) -> u64 { (lake.partitions() as u64 / 2).max(1) }

/// The files a round makes of `rows` rows, `bytes` of them in the log: one a node, where there is enough for each (`FOLD_EACH`),
/// and one for about every `FOLD_ROWS` (to the nearest: half as many would be a small file, which a merge writes again).
fn fold_files(rows: u64, bytes: u64, nodes: u64) -> u64 { nodes.min(bytes.div_ceil(FOLD_EACH)).max((rows + FOLD_ROWS / 2) / FOLD_ROWS) }

/// Tier one table's log up to segment `hwm`, at most `FOLD_ROWS` a fold at a time (the caller repeats). The leader only decides
/// and commits: the data work (reading the log and files, writing Parquet) is dealt out to the live `nodes` as jobs, SPMD
/// style. Returns the rows tiered and whether it's done.
/// An append table's tombstones (`{t}$deleted`) go first: its callers tier them up to `hwm` before it (`all_to_files`,
/// `App::tier_one`), so its files never hold a row changed by one no file says, and its entry can tell that changes wait for a
/// purge (`unpurged`, `TableMeta::torn`).
///
/// `lock`: the lake's, when the caller doesn't hold it (a tier step's). Then the fold runs outside it and takes it only to land
/// (`Fold::land`), as a merge does (`maintain`), so no write waits for one. A table whose entry changed meanwhile in what the
/// fold read (`folds_as`: an ALTER, another's fold) is folded again there and then, under the lock.
/// (Boxed where it is made: one copy of its body in the program, not one in each codegen unit that awaits it, step 16.)
pub fn tier_table<'a>(lake: &'a Lake, table: &'a str, hwm: u64, nodes: &'a [String], me: &'a str, lock: Option<&'a crate::lake_lock::LakeLock>) -> futures::future::BoxFuture<'a, Result<(u64, bool)>> {
    Box::pin(tier_table_body(lake, table, hwm, nodes, me, lock))
}

/// `tier_table`'s body, as its box polls it.
async fn tier_table_body(lake: &Lake, table: &str, hwm: u64, nodes: &[String], me: &str, lock: Option<&crate::lake_lock::LakeLock>) -> Result<(u64, bool)> {
    let entry = || async { lake.cat.get::<TableMeta>(&table_key(table)).await };
    let mut _held = None;
    if let Some(lock) = lock {
        let Some(meta) = entry().await? else { return Ok((0, true)) };
        let folded = fold(lake, table, &meta, hwm, nodes, me).await; // (outside the lock)
        if matches!(folded, Ok(None)) {
            return Ok((0, true));
        }
        let guard = lock.lock().await;
        let tiering = match lake.to.get() { Some(crate::log::To::Local(seq)) => Some(seq.tiering()), _ => None };
        _held = Some((guard, tiering)); // (writers paused by backpressure stay paused: `log::Pace`)
        let now = entry().await?;
        let fits = now.as_ref().and_then(folds_as).is_some_and(|now| Some(now) == folds_as(&meta));
        match (folded, now) {
            (Ok(Some(f)), Some(m)) if fits => return f.land(lake, table, m).await,
            (Err(e), _) if fits => return Err(e),
            (Ok(Some(f)), _) => delete_all(lake, f.written).await,
            _ => {} // (it failed on a table that changed under it: dropped, say)
        }
    }
    let Some(meta) = entry().await? else { return Ok((0, true)) };
    match fold(lake, table, &meta, hwm, nodes, me).await? {
        Some(f) => f.land(lake, table, meta).await,
        None => Ok((0, true)),
    }
}

/// What a fold reads a table's entry as: all of it but what others write there beside a fold (a merge's swap, a purge, a
/// bulk write's files, a commit's stamps), so a field added to the entry counts until it is named here. Its mark (`tiered`)
/// is in it: a fold lands on the mark it started from. A keyed table's files are ordered by commit, so one whose files took
/// rows meanwhile (`rows_at`) doesn't fit, nor does one whose older versions are positions once any of its files changed.
fn folds_as(m: &TableMeta) -> Option<serde_json::Value> {
    const OTHERS: [&str; 18] = [
        "sealed", "garbage", "garbage_deletes", "replaced", "versions", "purges", "torn", "sketch", "struct_ids", "struct_ids_after", "fed", // (its files' upkeep, and what fed its columns)
        "at", "stamped", "moments", "logged", "moved", "took", "named", // (`stamps`)
    ];
    let mut entry = serde_json::to_value(m).ok()?;
    let fields = entry.as_object_mut()?;
    OTHERS.iter().for_each(|f| drop(fields.remove(*f)));
    if !shadowing(m) {
        fields.remove("files");
    }
    if m.key.is_empty() {
        fields.remove("rows_at");
    }
    Some(entry)
}

/// A table's log rows written as new files (`fold`), for its entry to take (`land`).
struct Fold {
    files: Vec<DataFile>,
    history: Vec<DataFile>, // the versions a keyed table's fold let go, while its past is kept
    older: Option<Vec<DataFile>>, // where older versions are positions (`shadow`): its files before, with those of the rows these replace
    past_from: Option<(u64, u64)>,
    shadows: bool,
    upto: u64,            // the last segment folded
    rows: u64,            // the log's rows in it
    all: bool,            // that was all its log had, up to where the fold was asked
    written: Vec<String>, // every object it wrote: what goes when it can't land
}

/// `table`'s log rows after its mark and up to segment `hwm` as new files, `meta` its entry, left as it is: what to land
/// (`Fold`), or None when it has none. A keyed table's log is folded no further than where a view still to be filled from it
/// reads its rows (`views::fill_end`).
async fn fold(lake: &Lake, table: &str, meta: &TableMeta, hwm: u64, nodes: &[String], me: &str) -> Result<Option<Fold>> {
    let hwm = match meta.key.is_empty() || hwm <= meta.tiered {
        true => hwm, // (an append table's rows keep their own versions in its files: a filling reads those up to its end)
        false => crate::views::fill_end(lake, table).await?.map_or(hwm, |(_, end)| hwm.min(end)),
    };
    if hwm <= meta.tiered {
        return Ok(None);
    }
    let most = FOLD_ROWS * if as_they_lie(meta) { folds_at_once(lake) * nodes.len() as u64 } else { 1 };
    let (mut segs, mut n, mut bytes, mut first_ms) = (vec![], 0, 0, None); // (segment, this table's rows in it), up to `most`
    for (key, seg) in lake.cat.segments(&seg_key(meta.tiered + 1), &seg_key(hwm + 1)).await? {
        first_ms.get_or_insert(seg.ts_ms);
        let (len, rows) = seg.parts.get(table).map_or((0, 0), |p| p.iter().fold((0, 0), |(len, rows), p| (len + p.1, rows + p.2)));
        segs.push((key[2..].parse::<u64>()?, rows));
        (n, bytes) = (n + rows, bytes + len);
        if n >= most {
            break;
        }
    }
    if n == 0 {
        return Ok(None); // nothing new for this table (`expire` moves its mark along)
    }
    // The log's rows as new files, one range of segments per node (or fewer, `FOLD_EACH`; or more, about `FOLD_ROWS` each).
    // Keyed tables keep one row per key per file; older files still hold older versions until a compaction folds them.
    let upto = segs.last().map_or(hwm, |s| s.0);
    let mut meta = meta.clone(); // (as it will be once this landed)
    // A keyed table's past (I2): kept while `PONDRA_KEYED_PAST` is on, nobody else reads the table and it has no ttl, in a
    // lake at `format::HISTORY`, which it moves to here, or stays below while a node of a release before runs (that node's
    // leader would take the history files for the table's own: 11-30 audit H1). Otherwise it keeps none, and says so. A
    // round that can't tell yet (the catalog unread, a leader's first look not in) folds nothing: a past let go for it
    // would have a gap its later rounds read as whole (12-01 audit H2).
    if upsert(&meta) {
        let was_at = crate::format::of(&lake.cat).await?.format >= crate::format::HISTORY;
        let keep = meta.publish.is_empty() && meta.ttl.is_none() && keyed_past_on(lake) && crate::format::reached(lake, crate::format::HISTORY).await?;
        meta.past_from = match keep {
            false => None,
            true if was_at && meta.past_from.is_some() => meta.past_from,
            // (from here on, this round's folds keeping it: whole when none of it was folded yet; else from its last fold,
            // whose state its files are, and in time from the commit after it. One set before the lake was at the format
            // starts again here: its merges then may have let versions go unkept)
            true => Some(match meta.tiered {
                0 => (0, 0),
                v => (v, first_ms.unwrap_or_else(crate::log::now_ms)),
            }),
        };
    }
    let share = fold_files(n, bytes, nodes.len() as u64);
    let (mut jobs, mut from, mut acc, mut done) = (vec![], meta.tiered, 0, 0);
    for &(seg, r) in &segs {
        acc += r;
        if acc * share >= n * (jobs.len() as u64 + 1) || seg == upto {
            jobs.push(Job::new(table, &meta, Kind::Fold { after: from, upto: seg, rows: acc - done }));
            (from, done) = (seg, acc);
        }
    }
    let (history, files): (Vec<DataFile>, Vec<DataFile>) = deal(lake, jobs, nodes, me).await?.into_iter().partition(|f| f.until > 0);
    let one = meta.files.windows(2).all(|w| w[0].ord == w[1].ord); // (one generation, or none: nothing shadowed yet)
    meta.shadows = shadowing(&meta) && (meta.shadows || one);
    let (new, before): (Vec<String>, std::collections::HashSet<String>) = (files.iter().map(|f| f.path.clone()).collect(), meta.files.iter().flat_map(paths).collect());
    meta.files.extend(files);
    shadow(lake, table, &mut meta, &new, true).await?;
    let written = meta.files.iter().chain(&history).flat_map(paths).filter(|p| !before.contains(p)).collect();
    let (files, older): (Vec<DataFile>, Vec<DataFile>) = meta.files.into_iter().partition(|f| new.contains(&f.path));
    Ok(Some(Fold { files, history, older: meta.shadows.then_some(older), past_from: meta.past_from, shadows: meta.shadows, upto, rows: n, all: n < most, written }))
}

impl Fold {
    /// Into `meta`, `table`'s entry as it is under the lake's lock, and committed: the rows its files took, and whether that
    /// was all its log had.
    async fn land(mut self, lake: &Lake, table: &str, mut meta: TableMeta) -> Result<(u64, bool)> {
        meta.past_from = self.past_from;
        meta.versions.extend(self.history);
        let_go_history(&mut meta, crate::log::now_ms());
        crate::sketch::add(&mut meta, &mut self.files);
        meta.shadows = self.shadows;
        if let Some(older) = self.older {
            meta.files = older;
        }
        let rows = self.files.iter().map(|f| f.rows).sum();
        meta.files.extend(self.files);
        meta.tiered = self.upto;
        // (its rows may be older than those a bulk write put there meanwhile: `rows_at` never goes back, nor past the lake's commits)
        match self.upto > meta.rows_at {
            true => meta.rows_at = self.upto,
            false => meta.folded_late = self.upto,
        }
        // (Counted off before the commit is awaited: a round that fails on another table drops this
        // future while it waits, the commit lands all the same, and a count taken off after it was
        // never taken off, so the log looked forever undrained. Fewer counted is only a gauge's lag.)
        lake.backlog.folded(self.rows);
        if unpurged(lake, table, &meta).await? {
            meta.torn.get_or_insert(0); // (this write's: `stamps::stamp` gives it the commit)
        }
        lake.cat.commit(vec![(table_key(table), json(&meta))], &[]).await?;
        Ok((rows, self.all))
    }
}

/// The objects a file is: its own, and its delete files.
fn paths(f: &DataFile) -> Vec<String> { std::iter::once(f.path.clone()).chain(f.delete_files().cloned()).collect() }

/// Deletes objects no table names, 16 at a time, and lets go of their columns in memory: what work that can't land wrote.
async fn delete_all(lake: &Lake, objects: Vec<String>) {
    crate::hot::of(lake).forget(&objects.iter().map(|p| (p.clone(), 0)).collect::<Vec<_>>());
    futures::stream::iter(objects).for_each_concurrent(16, |p| async move { lake.delete(&p).await }).await
}

/// Every row of `table`'s log up to `upto` in its files, as a statement that moves its entry or another engine's
/// commit needs them (`ddl::still`, `iceberg::up_to_date`). Refused (40001: try again) while a view of a keyed
/// table is filled from its rows short of `upto` (`views::fill_end`): its log isn't folded that far meanwhile, as
/// changes of its rows wait for the filling too. (A filling whose end is set after this looks is set past `upto`.)
pub async fn all_to_files(lake: &Lake, table: &str, upto: u64, nodes: &[String], me: &str) -> Result<()> {
    let keyed = lake.cat.get::<TableMeta>(&table_key(table)).await?.is_some_and(|m| !m.key.is_empty());
    if let (true, Some((view, end))) = (keyed, crate::views::fill_end(lake, table).await?) {
        if end < upto {
            return Err(crate::codes::coded("40001", format!("could not serialize access: materialized view {view} is still being filled from {table}'s rows: try again once it is (in a moment)")));
        }
    }
    // (its tombstones first: `tier_table`)
    for t in [&crate::sys::deleted(table), table] {
        while !tier_table(lake, t, upto, nodes, me, None).await?.1 {}
    }
    Ok(())
}

/// `rows`, each batch worked out with the memory of the node's own work (`machine::own_work`), where the files they go to are made.
fn own_rows(mut rows: SendableRecordBatchStream) -> SendableRecordBatchStream {
    let schema = rows.schema();
    let next = futures::stream::poll_fn(move |cx| crate::machine::own_work(usize::MAX, || rows.poll_next_unpin(cx)));
    Box::pin(RecordBatchStreamAdapter::new(schema, next))
}

/// Keep a table's file count down, once its new rows are committed (so fresh rows never wait
/// for this). Append tables: once 8+ files are small, merge them, a group of 8 per node; a file
/// that is already 64 MB or 4M rows (what a merge writes at most) is left alone, so rows are
/// never merged twice. Keyed tables, once 8 files pile up, merge their newest run of files of
/// similar size (`run`); only when that run reaches the oldest file is the whole table rewritten.
/// Returns whether anything changed.
const MERGE_BYTES: u64 = 256 << 20; // input a merge job takes at most

/// Has a table's tidying fallen behind its writes (R1)? Small files past twice a merge's width (8), or as many generations of
/// a keyed table's files: then its merges and compactions aren't held back by the pacer (`pace`), so they keep up.
fn behind(small: usize, generations: usize) -> bool { small >= 16 || generations >= 16 }

/// `now_anyway` (`CHECKPOINT`): a keyed table that publishes is compacted whatever it holds, so
/// other engines see its rows as they are now.
///
/// `lock`: the lake's, when the caller doesn't hold it (a compaction step's, R1b). Then the merge or compaction runs outside
/// it and takes it only to swap its files in (`Swap`), a keyed table's past with them (the versions it let go, into its
/// history), so no commit waits for a big compaction; one whose files changed meanwhile (a purge, a CHECKPOINT's
/// compaction) is let go, its files and history deleted, for a later round. A table with struct ids to check does all of
/// it under the lock, as a caller that holds it does (None: CHECKPOINT's); a history is tidied under it (`tidy`). While it
/// merges so, the table is named (`BeingMerged`): a tier step leaves it be where it would let the merge go (`being_merged`).
pub async fn maintain(lake: &Lake, table: &str, nodes: &[String], me: &str, now_anyway: bool, lock: Option<&crate::lake_lock::LakeLock>) -> Result<bool> {
    let Some(lock) = lock else { return tidy(lake, table, nodes, me, now_anyway, None).await };
    let Some(meta) = lake.cat.get::<TableMeta>(&table_key(table)).await? else { return Ok(false) };
    if unchecked(&meta) {
        let _guard = lock.lock().await;
        return tidy(lake, table, nodes, me, now_anyway, None).await;
    }
    let _named = BeingMerged::of(lake, table)?; // (a tier step leaves it be where it would let the merge go: `being_merged`)
    let merged = merge(lake, table, &meta, nodes, me, now_anyway, false, &Default::default()).await?; // (outside the lock)
    let _guard = lock.lock().await;
    tidy(lake, table, nodes, me, now_anyway, Some(merged)).await
}

/// `maintain`'s work under the lake's lock: its merge (`merge`, or the one `merged` ran outside the lock, swapped in if
/// it still fits), its history tidied, its struct ids checked, its oldest files sealed; committed if anything changed.
async fn tidy(lake: &Lake, table: &str, nodes: &[String], me: &str, now_anyway: bool, merged: Option<Option<Swap>>) -> Result<bool> {
    let Some(mut meta) = lake.cat.get::<TableMeta>(&table_key(table)).await? else {
        if let Some(Some(swap)) = merged {
            swap.let_go(lake).await; // (dropped while it merged)
        }
        return Ok(false);
    };
    // (a table about to publish as Iceberg with a struct column: its files without the struct's field ids are rewritten
    // first, an append table's each alone, a keyed table's compacted whole: `unchecked`)
    let checking = merged.is_none() && unchecked(&meta);
    let (older, through) = match checking {
        true => without_struct_ids(lake, table, &mut meta, STRUCT_CHECKS).await?,
        false => Default::default(),
    };
    let changed = match merged {
        Some(Some(swap)) => swap.onto(lake, &mut meta).await,
        Some(None) => false,
        None => match merge(lake, table, &meta, nodes, me, now_anyway, checking, &older).await? {
            Some(swap) => {
                crate::metrics::add(&lake.node.metrics.merges_under_lock, 1);
                swap.apply(&mut meta);
                true
            }
            None => false,
        },
    };
    // (history merges wait out the pacer's rest too, unless asked for now: `pace`)
    let changed = match meta.versions.is_empty() || (!now_anyway && !lake.node.pacer.due()) {
        true => changed,
        false => tidy_history(lake, table, &mut meta, nodes, me).await? || changed,
    };
    if checking {
        // (done once the last file is read, or once a keyed table's compaction wrote every file again)
        let done = through.is_none() || !meta.key.is_empty() && !older.is_empty();
        (meta.struct_ids, meta.struct_ids_after) = (done, through.filter(|_| !done));
    }
    // The oldest inline files go into manifests once there are too many.
    if !crate::manifest::seal(lake, table, &mut meta).await? && !changed && !checking {
        return Ok(false);
    }
    lake.cat.commit(vec![(table_key(table), json(&meta))], &[]).await?;
    Ok(true)
}

/// What a merge or compaction did to a table (`merge`), to swap in under the lake's lock (`onto`): the files it read
/// (`gone`, each record as it was), the files that take their place (`came`, with the delete positions `shadow` gave
/// them), the history it kept, and the table's shape it merged as.
struct Swap {
    gone: Vec<DataFile>,
    came: Vec<DataFile>,
    history: Vec<DataFile>,
    shape: serde_json::Value,
    shadows: bool,
}

impl Swap {
    /// What a table's files are read as by a merge, besides the files themselves: its key, columns, how its rows combine,
    /// what reads it and whether it keeps its past (a merge keeping none lets versions go unkept). A change to any while it
    /// merged lets the merge go.
    fn shape(m: &TableMeta) -> serde_json::Value {
        serde_json::json!([m.key, m.merge, m.order, m.publish, m.shadows, keeps_past(m), m.columns().collect::<Vec<_>>()])
    }

    /// Is `meta` still what it merged: every file it read there, its record as it was, and the table's shape the same? A file's
    /// stamps are left out: a purge that makes the table whole moves them (`stamps::stamp`) on files it takes no row out of.
    /// One it does take rows out of has other `deletes`, which are compared, so the merge goes.
    fn fits(&self, meta: &TableMeta) -> bool {
        let record = |f: &DataFile| -> Option<serde_json::Value> {
            let mut v = serde_json::to_value(f).ok()?;
            for stamp in ["since", "gone", "deletes_added"] {
                v.as_object_mut()?.remove(stamp);
            }
            Some(v)
        };
        Swap::shape(meta) == self.shape && self.gone.iter().all(|g| meta.files.iter().any(|f| f.path == g.path && record(f) == record(g)))
    }

    /// Its files in the table's place of those it read.
    fn apply(self, meta: &mut TableMeta) {
        meta.versions.extend(self.history);
        replace(meta, &self.gone, self.came);
        meta.shadows = self.shadows;
    }

    /// Swaps it into `meta` if it still fits (`fits`), else lets it go (`let_go`): whether it did.
    async fn onto(mut self, lake: &Lake, meta: &mut TableMeta) -> bool {
        match self.fits(meta) {
            true => {
                // (the records let go are the table's as they are now: their stamps may have moved since they were read)
                self.gone = meta.files.iter().filter(|f| self.gone.iter().any(|g| g.path == f.path)).cloned().collect();
                crate::metrics::add(&lake.node.metrics.merges_swapped, 1);
                self.apply(meta);
                true
            }
            false => {
                crate::metrics::add(&lake.node.metrics.merges_let_go, 1);
                self.let_go(lake).await;
                false
            }
        }
    }

    /// Deletes the files it wrote, which no table names: its merge is done again by a later round.
    async fn let_go(self, lake: &Lake) {
        delete_all(lake, self.came.iter().chain(&self.history).flat_map(paths).collect()).await
    }
}

/// A table's merge or compaction (`maintain`), its files read as `meta` names them, the table left as it is: what to swap in
/// (`Swap`), or None when it has nothing to merge or waits out the pacer's rest. `checking`: its struct ids are checked,
/// `older` the files without them, rewritten.
#[allow(clippy::too_many_arguments)]
async fn merge(lake: &Lake, table: &str, meta: &TableMeta, nodes: &[String], me: &str, now_anyway: bool, checking: bool, older: &std::collections::HashSet<String>) -> Result<Option<Swap>> {
    let small: Vec<DataFile> = meta.files.iter().filter(|f| f.bytes < 64 << 20 && f.rows < 4_000_000).cloned().collect();
    let generations = meta.files.iter().map(|f| f.ord).collect::<std::collections::BTreeSet<_>>().len();
    let stale = now_anyway && !meta.publish.is_empty() && (generations > 1 || meta.files.iter().any(|f| !f.whole)) || !meta.key.is_empty() && !older.is_empty();
    // (its merges and compactions wait out the pacer's rest while the node's foreground runs, unless it fell behind or the
    // work is asked for now: `pace`, R1)
    if !now_anyway && !checking && !stale && !lake.node.pacer.due() && !behind(small.len(), generations) {
        return Ok(None);
    }
    let (shape, was) = (Swap::shape(meta), meta.shadows);
    let seen = if checking { lake.cat.committed() } else { 0 }; // (what it is checked for may be news to the node that writes it)
    if !meta.key.is_empty() && (generations >= 8 || stale || soon(meta, crate::log::now_ms())) {
        // Tables other engines read compact fully (they see keyed tables as of their last full
        // compaction); the rest merge size-tiered runs.
        let run = if meta.publish.is_empty() { run(&meta.files) } else { meta.files.clone() };
        let (job, kind) = match run.len() == meta.files.len() {
            true => (Kind::Compact { upto: meta.tiered, rows: 0 }, "compact"), // everything: one row per key, deletes dropped
            false => (Kind::Squash { files: run.clone() }, "squash"),
        };
        let (history, merged): (Vec<DataFile>, Vec<DataFile>) = crate::pace::slice(&lake.node, kind, deal(lake, vec![Job { seen, ..Job::new(table, meta, job) }], nodes, me)).await?.into_iter().partition(|f| f.until > 0);
        let new: Vec<String> = merged.iter().map(|f| f.path.clone()).collect();
        // (its delete markers, kept to shadow what's older: positions of its own files, `shadow`)
        let mut after = meta.clone();
        replace(&mut after, &run, merged);
        shadow(lake, table, &mut after, &new, false).await?;
        let came = after.files.into_iter().filter(|f| new.contains(&f.path)).collect();
        return Ok(Some(Swap { gone: run, came, history, shape, shadows: after.shadows }));
    }
    if !meta.key.is_empty() || !(small.len() >= 2 || meta.files.iter().any(mostly_deleted) || !older.is_empty()) {
        return Ok(None);
    }
    // Small files of one partition merge together (so each file keeps one): 8 of about one
    // size at a time (`class`), and all of them before they're sealed (manifests never change,
    // so they'd stay small).
    let sealing: std::collections::HashSet<&str> = crate::manifest::to_seal(meta).iter().map(|f| f.path.as_str()).collect();
    // (and of one spec: a merge of files split by an earlier one writes them under the table's own, `run`)
    let mut by_part: BTreeMap<(u32, &str, bool, u32), Vec<DataFile>> = BTreeMap::new();
    small.iter().for_each(|f| {
        let sealing = sealing.contains(f.path.as_str());
        by_part.entry((f.spec, f.part.as_str(), sealing, if sealing { 0 } else { class(f.bytes) })).or_default().push(f.clone())
    });
    let mut groups: Vec<Vec<DataFile>> = by_part.into_iter().flat_map(|((_, _, sealing, _), g)| {
        let (least, most) = if sealing { (2, 32) } else { (8, 8) };
        if g.len() < least {
            return vec![];
        }
        // …and at most MERGE_BYTES of input per job, whatever the count: what a job merges is
        // what it holds (its rows, and the Parquet file it is writing).
        let mut groups: Vec<Vec<DataFile>> = vec![];
        for f in g {
            match groups.last_mut() {
                Some(last) if last.len() < most && last.iter().map(|f| f.bytes).sum::<u64>() + f.bytes <= MERGE_BYTES => last.push(f),
                _ => groups.push(vec![f]),
            }
        }
        groups.retain(|g| g.len() > 1);
        groups
    }).collect();
    // A file a tenth or more of whose rows were deleted by position is rewritten without
    // them (a merge reads it so), alone if no merge took it: the purge that used to rewrite
    // every changed file every round, now for the files it pays for (ADR-029 §4).
    let merged: std::collections::HashSet<String> = groups.iter().flatten().map(|f| f.path.clone()).collect();
    groups.extend(meta.files.iter().filter(|f| (mostly_deleted(f) || older.contains(&f.path)) && !merged.contains(&f.path)).map(|f| vec![f.clone()]));
    if groups.is_empty() {
        return Ok(None);
    }
    let jobs: Vec<Job> = groups.iter().map(|g| Job::new(table, meta, Kind::Merge { files: g.clone(), alone: false })).collect();
    // (one after another on a node, each with the row group it reads and the one it writes, unless its caller or the table's
    // writes wait for them: nobody waits for a round's, and beside a load two held an eighth of its memory, ADR-117)
    let a_node = if now_anyway || checking || behind(small.len(), generations) { usize::MAX } else { 1 };
    let came = crate::pace::slice(&lake.node, "merge", deal_in_turn(lake, jobs, nodes, me, a_node)).await?;
    Ok(Some(Swap { gone: groups.concat(), came, history: vec![], shape, shadows: was }))
}

/// Is `m` to publish as Iceberg with a struct column, its files not yet checked for the struct's field ids
/// (`TableMeta::struct_ids`)? Then `maintain` takes it in the next round (`Brief::untidy`) and rewrites those without
/// them, and it publishes as Iceberg after that, not before (`outside::publish_named`). A table with no files has none to
/// check: it publishes at once, empty (ADR-028).
pub fn unchecked(m: &TableMeta) -> bool {
    !m.struct_ids && (!m.files.is_empty() || m.sealed.is_some()) && m.publish.iter().any(|f| f == "iceberg") && m.live().any(|(_, _, t)| crate::column::struct_fields_of(t).is_some())
}

/// The footers a round reads at most in `maintain`'s check of a table's files for struct field ids, as its other work is
/// bounded: a big table's check goes on over rounds (`TableMeta::struct_ids_after`), Iceberg held until it is done.
const STRUCT_CHECKS: usize = 256;

/// Of the next `at_most` files of `meta` by path, past where its check had got (`TableMeta::struct_ids_after`), those
/// whose struct columns' fields have no field ids, by their footers (`struct_ids`), sealed ones brought back inline to be
/// rewritten (`manifest::unseal`); and the last path read, or None once none is left. A file written meanwhile has them.
async fn without_struct_ids(lake: &Lake, table: &str, meta: &mut TableMeta, at_most: usize) -> Result<(std::collections::HashSet<String>, Option<String>)> {
    use futures::TryStreamExt;
    let list = crate::manifest::list(lake, meta).await?;
    // (each file with the manifest it is sealed in, if it is)
    let mut all: Vec<(DataFile, Option<usize>)> = meta.files.iter().map(|f| (f.clone(), None)).collect();
    for (i, m) in list.iter().enumerate() {
        all.extend(crate::manifest::files(lake, m).await?.into_iter().map(|f| (f, Some(i))));
    }
    all.retain(|(f, _)| meta.struct_ids_after.as_ref().is_none_or(|after| f.path > *after));
    all.order_by(|a, b| a.0.path.cmp(&b.0.path));
    let through = (all.len() > at_most).then(|| all[at_most - 1].0.path.clone());
    all.truncate(at_most);
    let ctx = lake.session();
    let files: Vec<DataFile> = all.iter().map(|(f, _)| f.clone()).collect();
    let given: Vec<bool> = futures::stream::iter(files).map(|f| struct_ids(lake, &ctx, f)).buffered(16).try_collect().await?;
    let (lacking, mut which): (std::collections::HashSet<String>, Vec<usize>) = (
        all.iter().zip(&given).filter(|(_, given)| !**given).map(|((f, _), _)| f.path.clone()).collect(),
        all.iter().zip(&given).filter(|(_, given)| !**given).filter_map(|((_, i), _)| *i).collect(),
    );
    which.sort_unstable();
    which.dedup();
    crate::manifest::unseal(lake, table, meta, list, &which).await?;
    Ok((lacking, through))
}

/// The footer of a Parquet file of the lake's, whose size its record keeps.
async fn footer(lake: &Lake, ctx: &datafusion::prelude::SessionContext, f: &DataFile) -> Result<std::sync::Arc<datafusion::parquet::file::metadata::ParquetMetaData>> {
    let url = crate::scan::listed(&lake.full(&f.path))?;
    let store = ctx.runtime_env().object_store(&url)?;
    let object = object_store_df::ObjectMeta { location: url.prefix().clone(), last_modified: Default::default(), size: f.bytes, e_tag: None, version: None };
    datafusion::datasource::physical_plan::parquet::metadata::DFParquetMetadata::new(store.as_ref(), &object).fetch_metadata().await.with_context(|| format!("{}: its Parquet footer", f.path))
}

/// Do a file's struct columns' fields have their field ids (`field_ids`)? Its Parquet footer says. A file whose size
/// its record doesn't keep is taken as having none (rewriting it costs a write, nothing else), and so is one in another
/// format (`DataFile::format`), kept from before the table went back to Parquet to publish: it has no Parquet footer,
/// and other engines don't read it until it is rewritten in Parquet (`file_formats::published`).
async fn struct_ids(lake: &Lake, ctx: &datafusion::prelude::SessionContext, f: DataFile) -> Result<bool> {
    use datafusion::parquet::arrow::PARQUET_FIELD_ID_META_KEY as ID;
    if f.bytes == 0 || !f.format.is_empty() {
        return Ok(false);
    }
    let md = footer(lake, ctx, &f).await?;
    let schema = datafusion::parquet::arrow::parquet_to_arrow_schema(md.file_metadata().schema_descr(), None)?;
    Ok(schema.fields().iter().all(|c| match c.data_type() {
        datafusion::arrow::datatypes::DataType::Struct(fs) => fs.iter().all(|f| f.metadata().contains_key(ID)),
        _ => true,
    }))
}

/// A file a tenth or more of whose rows were deleted by position: `maintain` rewrites it.
/// An upsert table that others read, each round (ADR-029 §4): the rows its new files shadow in
/// older ones — older versions of their keys — and the new files' delete markers become positions,
/// so other engines read one row per key between compactions (`outside::publishable`). Pondra's own
/// reads pass over them: the newest row per key is theirs anyway (`query::files_once`). `older`:
/// look for the new keys in the older files (a squash's output shadows nothing new).
/// (Boxed where it is made: one copy of its body and its drop glue in the program, not one in each codegen unit that awaits it, step 16.)
fn shadow<'a>(lake: &'a Lake, table: &'a str, meta: &'a mut TableMeta, new: &'a [String], older: bool) -> futures::future::BoxFuture<'a, Result<()>> {
    Box::pin(shadow_body(lake, table, meta, new, older))
}

/// `shadow`'s body, as its box polls it.
async fn shadow_body(lake: &Lake, table: &str, meta: &mut TableMeta, new: &[String], older: bool) -> Result<()> {
    use datafusion::arrow::{array::AsArray, datatypes::Int64Type};
    use datafusion::prelude::{col, ident};
    meta.shadows &= shadowing(meta); // (published no longer, say: positions stop, and start again after a compaction)
    if !meta.shadows || new.is_empty() {
        return Ok(());
    }
    let (ctx, marked) = (lake.session(), meta.columns().any(|(c, _)| c == "_deleted"));
    let cols: Vec<(String, String)> = meta.columns().filter(|(c, _)| meta.key.iter().any(|k| k == c) || *c == "_deleted").map(|(c, t)| (c.to_string(), t.to_string())).collect();
    let schema = schema(&cols)?;
    let places = |b: Vec<RecordBatch>| b.iter().flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().iter().map(|p| *p as u64).collect::<Vec<_>>()).collect::<Vec<u64>>();
    let mut hit: Vec<(String, Vec<u64>)> = vec![];
    let mut fresh: Vec<(u64, datafusion::prelude::DataFrame)> = vec![]; // (each new file's keys, by its generation)
    for f in meta.files.iter().filter(|f| new.contains(&f.path)) {
        let df = crate::lake_scan::placed(lake, &ctx, f, &schema).await?;
        fresh.push((f.ord, df.clone().select(meta.key.iter().map(|k| ident(k).alias(format!("__k_{k}"))).collect::<Vec<_>>())?));
        if marked {
            hit.push((f.path.clone(), places(df.filter(col("_deleted").is_true())?.select_columns(&[crate::file_formats::PLACE])?.collect().await?)));
        }
    }
    for f in meta.files.iter().filter(|_| older) {
        let Some(newer) = fresh.iter().filter(|(ord, _)| *ord > f.ord).map(|(_, k)| k.clone()).reduce(|a, b| a.union(b).expect("the same columns")) else { continue };
        let on = crate::engine::alike(meta.key.iter().map(|k| (k.clone(), format!("__k_{k}"))));
        let df = crate::lake_scan::placed(lake, &ctx, f, &schema).await?.join_on(newer, datafusion::common::JoinType::LeftSemi, on)?;
        hit.push((f.path.clone(), places(df.select_columns(&[crate::file_formats::PLACE])?.collect().await?)));
    }
    let folder = meta.folder(table).to_string();
    for (path, at) in hit.into_iter().filter(|(_, at)| !at.is_empty()) {
        let (p, rows, bytes) = write_positions(lake, &folder, at.iter().map(|i| (lake.full(&path), *i)).collect()).await?;
        let f = meta.files.iter_mut().find(|f| f.path == path).expect("the table's");
        f.deletes.push(crate::scan::Delete::Positions { path: p, file: lake.full(&path), rows, bytes });
        f.deleted += at.len() as u64;
    }
    Ok(())
}

/// An upsert table (newest wins: no merge functions, no `order_by`) that others read.
fn shadowing(meta: &TableMeta) -> bool { upsert(meta) && !meta.publish.is_empty() }

/// Newest wins: a keyed table without merge functions or `order_by`.
pub(crate) fn upsert(meta: &TableMeta) -> bool { !meta.key.is_empty() && meta.merge.is_empty() && meta.order.is_none() }

/// I2 (step 5), with `PONDRA_KEYED_PAST` (on unless set off): an upsert table nobody else reads keeps its past from
/// `past_from` on, which its making sets (`past_from_making`) or else a tier round (both check the setting and the lake's
/// format: `tier_table`). Its folds and merges keep
/// one row per key in its files, as always, and the versions they let go in its history (`TableMeta::versions`), each
/// with its `_ord`, until their next version is older than its retention. Published (a share publishes it), it keeps none
/// and is read only as it is: a table's publish only grows, and the two that take it away say where their past is whole
/// again (a clone's from its own first round, `ddl::clone`; a replaced one's, set aside, from nowhere, `replace.rs`).
pub(crate) fn keeps_past(meta: &TableMeta) -> bool { upsert(meta) && meta.publish.is_empty() && meta.ttl.is_none() && meta.past_from.is_some() }

/// A keyed table made now keeps its past whole from its making, when it will keep one (`keeps_past`): `PONDRA_KEYED_PAST`
/// on, nobody else reading it, and every node of the lake reading history files (asked without waiting: a leader that only
/// just took over hasn't looked yet). Else none until a tier round may.
pub(crate) async fn past_from_making(lake: &Lake, meta: &TableMeta) -> Option<(u64, u64)> {
    let keeps = upsert(meta) && meta.publish.is_empty() && meta.ttl.is_none() && keyed_past_on(lake);
    (keeps && crate::format::require_now(lake, crate::format::HISTORY, "a keyed table's past").await.is_ok()).then_some((0, 0))
}

/// `PONDRA_KEYED_PAST`: on unless set off (`off`, `0`, `false` or `no`), as `PONDRA_HISTORY` is. (A node's `Bool` is off
/// unset: `settings::tests::defaults_read`.)
fn keyed_past_on(lake: &Lake) -> bool { lake.node.settings.get("PONDRA_KEYED_PAST").is_none_or(|v| crate::settings::on(v) != Some(false)) }

/// How long a table keeps its past (ms): its retention, or the lake's.
fn keep_ms(meta: &TableMeta) -> u64 { meta.retention_secs.map_or(crate::ddl::KEEP_MS, |s| s * 1000) }

/// A keyed table's history files whose last version left its retention go, after the grace as replaced files do. (Not
/// `TableMeta::discard`: a history file is no file of the table's, which its past would read.) The newest version and
/// time (ms) their versions left the past by: a file's `ord`, its job's last segment, which every version it let go was
/// replaced by then, and its `until`.
fn let_go_history(meta: &mut TableMeta, now: u64) -> (u64, u64) {
    let keep = keep_ms(meta);
    let (gone, kept): (Vec<DataFile>, Vec<DataFile>) = std::mem::take(&mut meta.versions).into_iter().partition(|f| f.until + keep < now);
    meta.versions = kept;
    let left = gone.iter().fold((0, 0), |(v, ms), f| (v.max(f.ord), ms.max(f.until)));
    meta.garbage.extend(gone.into_iter().map(|f| (f.path, now)));
    past_after(meta, left);
    left
}

/// A table keeping its past has it whole only from after the versions that left it (`left`: the newest version and time
/// they left it by), as a fold or `tidy_history` let them go: `AT` before that is refused, as an append table's past is
/// past a purge (`past::kept_since`). A table keeping none keeps none: set, it would say the past is whole from there,
/// across the versions let go while none was kept (12-01 audit H2).
fn past_after(meta: &mut TableMeta, left: (u64, u64)) {
    if let (Some((v, ms)), true) = (meta.past_from, left != (0, 0)) {
        meta.past_from = Some((v.max(left.0), ms.max(left.1)));
    }
}

/// The newest version and time (ms) that the versions in `files` that left the past before `from` (ms) left it by: the
/// ones a history merge leaves out (`Kind::History`). A row written without its `_dead_in` counts as its file's `ord`.
async fn left_before(lake: &Lake, meta: &TableMeta, files: &[DataFile], from: u64) -> Result<(u64, u64)> {
    use datafusion::arrow::{array::AsArray, datatypes::Int64Type};
    use datafusion::functions_aggregate::expr_fn::max;
    use datafusion::prelude::{arrow_cast, ident, lit};
    let ctx = lake.session();
    let df = crate::query::files_once(lake, &ctx, &files.iter().collect::<Vec<_>>(), meta, &history_schema(meta)?).await?;
    let (at, ord) = (arrow_cast(ident("_dead_at"), lit("Int64")), files.iter().map(|f| f.ord).max().unwrap_or(0) as i64);
    let dead_in = datafusion::functions::expr_fn::coalesce(vec![ident("_dead_in"), lit(ord)]);
    let b = df.filter(at.clone().lt(lit(from as i64 * 1000)))?.aggregate(vec![], vec![max(dead_in).alias("v"), max(at).alias("t")])?.collect().await?;
    let value = |i: usize| b.iter().find(|b| b.num_rows() > 0).map(|b| b.column(i).as_primitive::<Int64Type>()).filter(|c| c.is_valid(0)).map_or(0, |c| c.value(0).max(0) as u64);
    Ok((value(0), value(1) / 1000))
}

/// A keyed table's history files to merge (I2): 8 or more of about one size (`class`), 8 at a time and at most
/// `MERGE_BYTES` of them a job, as an append table's small files merge. A fold or merge writes one a job, so a table
/// updated every round would otherwise gather one a round for its whole retention.
fn history_runs(meta: &TableMeta) -> Vec<Vec<DataFile>> {
    let mut by_class: BTreeMap<u32, Vec<&DataFile>> = BTreeMap::new();
    meta.versions.iter().for_each(|f| by_class.entry(class(f.bytes)).or_default().push(f));
    by_class.into_values().filter(|g| g.len() >= 8).flat_map(|g| {
        let mut runs: Vec<Vec<DataFile>> = vec![];
        for f in g {
            match runs.last_mut() {
                Some(last) if last.len() < 8 && last.iter().map(|f| f.bytes).sum::<u64>() + f.bytes <= MERGE_BYTES => last.push(f.clone()),
                _ => runs.push(vec![f.clone()]),
            }
        }
        runs.retain(|r| r.len() > 1);
        runs
    }).collect()
}

/// Whether `history_runs` has a run to merge, without making them (`Brief::of`, each commit).
fn history_untidy(meta: &TableMeta) -> bool {
    let mut by_class: BTreeMap<u32, usize> = BTreeMap::new();
    meta.versions.iter().for_each(|f| *by_class.entry(class(f.bytes)).or_default() += 1);
    by_class.values().any(|n| *n >= 8)
}

/// A keyed table's history kept tidy in `maintain` (I2): files whose last version left the past go, and runs of about one
/// size merge, the versions past the retention left out (`Kind::History`). Whether it changed anything.
async fn tidy_history(lake: &Lake, table: &str, meta: &mut TableMeta, nodes: &[String], me: &str) -> Result<bool> {
    let now = crate::log::now_ms();
    let before = meta.versions.len();
    let mut left = let_go_history(meta, now);
    let runs = history_runs(meta);
    if !runs.is_empty() {
        let from = now.saturating_sub(keep_ms(meta));
        for run in &runs {
            let (v, ms) = left_before(lake, meta, run, from).await?;
            left = (left.0.max(v), left.1.max(ms));
        }
        let jobs = runs.iter().map(|r| Job::new(table, meta, Kind::History { files: r.clone(), from })).collect();
        let merged = crate::pace::slice(&lake.node, "history", deal(lake, jobs, nodes, me)).await?;
        let old: std::collections::HashSet<String> = runs.concat().into_iter().map(|f| f.path).collect();
        meta.versions.retain(|f| !old.contains(&f.path));
        meta.garbage.extend(old.into_iter().map(|p| (p, now)));
        meta.versions.extend(merged);
    }
    past_after(meta, left);
    Ok(!runs.is_empty() || meta.versions.len() != before)
}

fn mostly_deleted(f: &DataFile) -> bool { f.deleted > 0 && f.deleted * 10 >= f.rows }

/// UPDATE, DELETE and MERGE leave an append table's old rows in its files, and reads leave them
/// out (`query::current`, against `{t}$deleted`). A purge turns them into positions (ADR-029 §4):
/// each file holding one gets an Iceberg position-delete file naming its rows' places
/// (`DataFile::deletes`), which reads skip unread and other engines see (Iceberg as delete files,
/// Delta as deletion vectors) — no file rewritten; a file mostly deleted is rewritten later
/// (`maintain`). Every round for a table that is published, or that a door asked for whole lately (`Rounds::asked`), else once `PONDRA_PURGE_ROWS`
/// (100,000) old rows or a tenth of the table wait. It covers the changes whose old rows are all
/// in files and whose tombstones are too (commits up to both tables' `tiered`), and says so
/// (`TableMeta::purges`). `now_anyway`: whatever waits (`CHECKPOINT`).
/// A `{t}$deleted` file whose changes were all purged goes once every reader has passed that
/// purge (`retain_ms` later: a reader with an older entry for the table still needs it).
/// (Boxed where it is made: one copy of its body and its drop glue in the program, not one in each codegen unit that awaits it, step 16.)
pub fn purge<'a>(lake: &'a Lake, table: &'a str, nodes: &'a [String], me: &'a str, retain_ms: u64, now_anyway: bool) -> futures::future::BoxFuture<'a, Result<bool>> {
    Box::pin(purge_body(lake, table, nodes, me, retain_ms, now_anyway))
}

/// Do changes of append table `table` (its entry `meta`) wait for a purge, their tombstones in `{t}$deleted`'s files?
pub async fn unpurged(lake: &Lake, table: &str, meta: &TableMeta) -> Result<bool> {
    if !meta.changed || !meta.key.is_empty() {
        return Ok(false);
    }
    Ok(lake.cat.meta(&table_key(&crate::sys::deleted(table))).await?.is_some_and(|d| meta.purged() < d.tiered))
}

/// A door asks for `table` whole: its purges run every round for a while (`ASKED_MS`).
pub fn ask(lake: &Lake, table: &str) -> Result<()> {
    let rounds = lake.state::<Rounds>()?;
    let (mut asked, now) = (rounds.asked.lock().unwrap_or_else(std::sync::PoisonError::into_inner), crate::log::now_ms());
    asked.retain(|_, at| now < *at + ASKED_MS);
    asked.insert(table.to_string(), now);
    Ok(())
}

/// Leader, under the lake's lock: table `table`'s entry once no changed row waits in its files, as a door asks for it that
/// hands them to other engines (`App::whole`): purged now, and every round for a while after (`Rounds::asked`), so the next
/// asks find it so. While it merges, a table whose files are whole without the changes that wait is given as it is, only
/// older, as a published one is then. A backup's, whose files never change, is refused by name. None: no such table.
pub async fn whole(lake: &Lake, table: &str, nodes: &[String], me: &str, retain_ms: u64) -> Result<Option<TableMeta>> {
    let Some(meta) = lake.cat.get::<TableMeta>(&table_key(table)).await? else { return Ok(None) };
    if meta.torn.is_none() && !unpurged(lake, table, &meta).await? {
        return Ok(Some(meta));
    }
    ask(lake, table)?;
    if meta.torn.is_none() && being_merged(lake)?.contains(table) {
        return Ok(Some(meta));
    }
    anyhow::ensure!(!crate::backup::frozen(lake), crate::codes::coded("0A000", format!("{table} holds changed rows still in its files, and a backup's tables never change: read it with Pondra, or CHECKPOINT the lake before it is backed up")));
    // (both to the later mark of the two: tombstones folded further than their rows would leave changes waiting after the
    // purge, and the next ask would come here again; a node from before folded a table's rows first)
    let mark = lake.cat.get::<TableMeta>(&table_key(&crate::sys::deleted(table))).await?.map_or(0, |d| d.tiered);
    all_to_files(lake, table, meta.tiered.max(mark), nodes, me).await?;
    purge(lake, table, nodes, me, retain_ms, true).await?;
    lake.cat.get::<TableMeta>(&table_key(table)).await
}

/// The version a purge of `meta` writes is of the time the last of its changes came to files (`stamps::dated`): its own rows', or
/// their tombstones' (`dmeta`, its `{t}$deleted`).
fn of_its_changes(meta: &mut TableMeta, dmeta: &TableMeta) {
    if let Some(ms) = [&*meta, dmeta].into_iter().filter_map(|m| m.moments.last()).map(|(_, ms)| *ms).max() {
        crate::stamps::dated(meta, ms);
    }
}

/// `purge`'s body, as its box polls it.
async fn purge_body(lake: &Lake, table: &str, nodes: &[String], me: &str, retain_ms: u64, now_anyway: bool) -> Result<bool> {
    use crate::sys::{deleted, with_sys};
    use crate::text::VERSION;
    let Some(mut meta) = lake.cat.get::<TableMeta>(&table_key(table)).await?.filter(|m| m.changed && m.key.is_empty()) else { return Ok(false) };
    let Some(mut dmeta) = lake.cat.get::<TableMeta>(&table_key(&deleted(table))).await? else { return Ok(false) };
    // The changes whose old rows are all in files and whose tombstones are too: up to `{t}$deleted`'s mark, when the
    // table has no rows in the log before it (an idle table's mark stays where it was: `expire`), else to its own.
    let (after, now) = (meta.purged(), crate::log::now_ms());
    let upto = match meta.tiered < dmeta.tiered && after < dmeta.tiered {
        true => match waiting(lake, meta.tiered, Some(dmeta.tiered), |t| Some(if t == table { meta.tiered } else { u64::MAX })).await?.get(table) {
            Some(rows) if *rows > 0 => meta.tiered,
            _ => dmeta.tiered,
        },
        false => meta.tiered.min(dmeta.tiered),
    };
    let within = datafusion::prelude::col(VERSION).between(datafusion::prelude::lit(after as i64 + 1), datafusion::prelude::lit(upto as i64));
    let gone = match upto > after {
        true => crate::manifest::pruned(lake, &dmeta, None, &[within], &with_sys(&dmeta).schema()?).await?,
        false => vec![],
    };
    let waiting: u64 = gone.iter().map(|f| f.rows).sum();
    let rows = meta.files.iter().map(|f| f.rows).sum::<u64>() + meta.sealed.as_ref().map_or(0, |s| s.rows);
    let at_least = crate::env::value("PONDRA_PURGE_ROWS");
    let asked = lake.state::<Rounds>()?.asked.lock().unwrap_or_else(std::sync::PoisonError::into_inner).get(table).is_some_and(|at| now < at + ASKED_MS);
    if upto <= after || (!now_anyway && meta.publish.is_empty() && !asked && waiting < at_least && waiting * 10 < rows) {
        // (nothing to purge yet; the old rows past the table's retention may still go, and the mark of a table with none left)
        let whole = upto <= after && meta.torn.take().is_some();
        if whole {
            of_its_changes(&mut meta, &dmeta);
        }
        if settle(&mut meta, &mut dmeta, now, retain_ms) || whole {
            lake.cat.commit(vec![(table_key(table), json(&meta)), (table_key(&deleted(table)), json(&dmeta))], &[]).await?;
        }
        return Ok(false);
    }
    // The files that can hold an old row: by their `_row_id` and `_version` ranges.
    let mut dead = dead(lake, &gone, after, upto).await?;
    dead.sort_unstable();
    let holds = |r: &dyn crate::bounds::Ranged| crate::sys::holds(&dead, r);
    let (list, mut sealed, mut hit) = (crate::manifest::list(lake, &meta).await?, vec![], vec![]);
    for (i, m) in list.iter().enumerate().filter(|(_, m)| holds(*m)) {
        let files: Vec<DataFile> = crate::manifest::files(lake, m).await?.into_iter().filter(|f| holds(f)).collect();
        if !files.is_empty() {
            sealed.push(i);
            hit.extend(files);
        }
    }
    hit.extend(meta.files.iter().filter(|f| holds(*f)).cloned());
    if !hit.is_empty() {
        crate::manifest::unseal(lake, table, &mut meta, list, &sealed).await?; // (a sealed file's record changes: it comes back inline)
        // A job per partition (a delete file holds one, as Iceberg asks), of bounded size.
        let mut groups: Vec<Vec<DataFile>> = vec![];
        hit.order_by(|a, b| (a.spec, &a.part).cmp(&(b.spec, &b.part)));
        for f in hit.iter().cloned() {
            match groups.last_mut() {
                Some(g) if (g[0].spec, &g[0].part) == (f.spec, &f.part) && g.iter().map(|f| f.bytes).sum::<u64>() + f.bytes <= MERGE_BYTES => g.push(f),
                _ => groups.push(vec![f]),
            }
        }
        let jobs = groups.into_iter().map(|files| Job::new(table, &meta, Kind::Positions { files, gone: gone.clone(), after, upto })).collect();
        for f in crate::pace::slice(&lake.node, "positions", deal(lake, jobs, nodes, me)).await? { // (timed, never held back: a change's purge)
            if let Some(mine) = meta.files.iter_mut().find(|m| m.path == f.path) {
                // (the same file, with the positions deleted from it. What its record here says of the deletes it had stays: a
                // file back from a manifest is marked with them, `manifest::unseal`, for `stamps::stamp` to see it took more)
                *mine = DataFile { since: mine.since, deletes_added: std::mem::take(&mut mine.deletes_added), ..f };
            }
        }
        // (sealed again by `maintain`, once it has rewritten the files mostly deleted)
    }
    meta.purges.push((upto, now));
    of_its_changes(&mut meta, &dmeta);
    meta.torn = None; // (`upto` covers every change its files hold rows of: the tombstones were tiered first)
    settle(&mut meta, &mut dmeta, now, retain_ms);
    lake.cat.commit(vec![(table_key(table), json(&meta)), (table_key(&deleted(table)), json(&dmeta))], &[]).await?;
    Ok(true)
}

/// Drops `{t}$deleted`'s files once every reader has passed the purge that covered them and they
/// are older than the table's retention, the past `AT (…)` reads (ADR-043), and says from where the
/// table is still whole (`past_from`). The newest purge every reader has passed, and those after it,
/// are kept. Whether anything changed.
fn settle(meta: &mut TableMeta, dmeta: &mut TableMeta, now: u64, retain_ms: u64) -> bool {
    // (a purge of a leader whose clock was ahead of this one's is as new as can be, not as old)
    let Some(i) = meta.purges.iter().rposition(|p| now.saturating_sub(p.1) >= retain_ms) else { return false };
    let settled = meta.purges[i].0 as i64;
    let kept = now.saturating_sub(meta.retention_secs.map_or(crate::ddl::KEEP_MS, |s| s * 1000)) as i64 * 1000;
    use crate::bounds::Ranged;
    let version = |f: &DataFile| f.longs(crate::text::VERSION).map(|(_, hi)| hi);
    let newest = |f: &DataFile| match f.end(crate::text::UPDATED, &crate::sys::time(), true) {
        Some(datafusion::common::ScalarValue::TimestampMicrosecond(Some(us), _)) => Some(us),
        _ => None,
    };
    let done: Vec<DataFile> = dmeta.files.iter().filter(|f| version(f).is_some_and(|hi| hi <= settled) && newest(f).is_some_and(|us| us < kept)).cloned().collect();
    if i == 0 && done.is_empty() {
        return false;
    }
    meta.purges.drain(..i);
    if let (Some(v), Some(us)) = (done.iter().filter_map(version).max(), done.iter().filter_map(newest).max()) {
        meta.past_from = Some(meta.past_from.unwrap_or_default().max((v as u64, us as u64 / 1000)));
    }
    replace(dmeta, &done, vec![]);
    true
}

/// The places in file `f` of the rows `dead` names: from its
/// lineage (a row's id is its first plus its place), else from its rows' own system columns, read
/// in order, every row (the ones deleted before too, whose places count).
async fn positions_of(lake: &Lake, meta: &TableMeta, f: &DataFile, dead: &crate::old_rows::OldRows) -> Result<Vec<u64>> {
    if let Some(l) = f.lineage {
        return Ok(dead.of_ids(l.first..l.first + f.rows as i64).filter(|(_, v)| *v == l.version as i64).map(|(id, _)| (id - l.first) as u64).collect());
    }
    let s = schema(&[(crate::text::ROW_ID.into(), "Int64".into()), (crate::text::VERSION.into(), "Int64".into())])?;
    let every = DataFile { deletes: vec![], ..f.clone() };
    let (mut out, mut at) = (vec![], 0u64);
    for b in crate::query::files_once(lake, &lake.session_with(1), &[&every], meta, &s).await?.collect().await? {
        dead.each(b.column(0), b.column(1), |i| out.push(at + i as u64));
        at += b.num_rows() as u64;
    }
    Ok(out)
}

/// Every row id of a file, by place (its deletes aside): from its lineage, or its `_row_id` column.
pub async fn ids_of(lake: &Lake, meta: &TableMeta, f: &DataFile) -> Result<Vec<i64>> {
    use datafusion::arrow::{array::AsArray, datatypes::Int64Type};
    if let Some(l) = f.lineage {
        return Ok((l.first..l.first + f.rows as i64).collect());
    }
    anyhow::ensure!(f.sys, "{}: its rows have no ids (written before Pondra 0.19)", f.path);
    let (s, every) = (schema(&[(crate::text::ROW_ID.into(), "Int64".into())])?, DataFile { deletes: vec![], ..f.clone() });
    let mut out = vec![];
    for b in crate::query::files_once(lake, &lake.session_with(1), &[&every], meta, &s).await?.collect().await? {
        out.extend(b.column(0).as_primitive::<Int64Type>().values());
    }
    Ok(out)
}

/// Iceberg's position deletes (format v2): each row a data file's name, as the table's Iceberg
/// metadata gives it, and a row's place in that file, sorted, in one Parquet file in the table's
/// folder (`_deletes/`). Pondra's own deletes are kept so (`purge`); its reads skip them, and other
/// engines read them as they read their own. The file's path in the lake, rows and bytes.
pub async fn write_positions(lake: &Lake, folder: &str, mut rows: Vec<(String, u64)>) -> Result<(String, u64, u64)> {
    use datafusion::arrow::array::{Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    rows.sort();
    let field = |n: &str, t: DataType, id: i64| Field::new(n, t, false).with_metadata([("PARQUET:field_id".to_string(), id.to_string())].into());
    let schema = std::sync::Arc::new(Schema::new(vec![field("file_path", DataType::Utf8, 2147483546), field("pos", DataType::Int64, 2147483545)]));
    let columns: Vec<datafusion::arrow::array::ArrayRef> = vec![std::sync::Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.0.as_str()))), std::sync::Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1 as i64)))];
    let mut buf = vec![];
    let props = WriterProperties::builder().set_compression(Compression::ZSTD(ZstdLevel::default())).build();
    let mut w = ArrowWriter::try_new(&mut buf, schema.clone(), Some(props))?;
    w.write(&RecordBatch::try_new(schema, columns)?)?;
    w.close()?;
    let (path, bytes) = (format!("data/{folder}/_deletes/{}.parquet", uuid::Uuid::new_v4()), buf.len() as u64);
    lake.put(&path, buf).await?;
    Ok((path, rows.len() as u64, bytes))
}

/// The old rows of the changes in (after, upto]: (`_row_id`, `_version`) pairs, from `{t}$deleted` files.
async fn dead(lake: &Lake, gone: &[DataFile], after: u64, upto: u64) -> Result<Vec<(i64, i64)>> {
    use datafusion::arrow::{array::AsArray, datatypes::Int64Type};
    let mut out = vec![];
    for b in dead_rows(lake, gone, after, upto).await?.collect().await? {
        let (ids, versions) = (b.column(0).as_primitive::<Int64Type>(), b.column(1).as_primitive::<Int64Type>());
        out.extend(ids.iter().zip(versions.iter()).filter_map(|(i, v)| Some((i?, v?))));
    }
    Ok(out)
}

async fn dead_rows(lake: &Lake, gone: &[DataFile], after: u64, upto: u64) -> Result<datafusion::prelude::DataFrame> {
    use datafusion::prelude::{col, lit};
    let ctx = lake.session();
    let within = col(crate::text::VERSION).between(lit(after as i64 + 1), lit(upto as i64));
    let mut parts = vec![]; // (one read of each format's files)
    for (format, gone) in crate::file_formats::by_format(gone)? {
        let paths: Vec<String> = gone.iter().map(|f| lake.full(&f.path)).collect();
        parts.push(crate::file_formats::read(&ctx, format, paths, None).await?.filter(within.clone())?.select(vec![col(crate::text::ROW_ID).alias("__id"), col("_old_version").alias("__v")])?);
    }
    let mut parts = parts.into_iter();
    Ok(match parts.next() {
        None => ctx.read_empty()?.select(vec![lit(0i64).alias("__id"), lit(0i64).alias("__v")])?.limit(0, Some(0))?,
        Some(first) => parts.try_fold(first, |all, next| all.union(next))?,
    })
}

/// Rows under which a keyed table's newest generations count as one size class (`natural`): rewriting so few rows takes a
/// moment, while each part left beside the others costs every read of the table a scan and an anti join on its key (P1's
/// filtered read, 12-15: 31-36 ms over 4 or 5 parts, 21-27 over 2, 13 over 1). So a small last generation (a CHECKPOINT's remainder) doesn't keep
/// the ones before it out of a run.
const ONE_CLASS: u64 = 64 << 10;

/// How long a keyed table's files go unchanged before it counts as quiet (`quiet_from`): then its newest run of small
/// generations, under `ONE_CLASS` rows together, is merged from 2 generations, not 4. A table written to every round or
/// two never is, so it pays no more than the 4 rule; one that stopped pays one merge of its last small run, and another
/// only after a new generation and another window.
const QUIET_MS: u64 = 30_000;

/// A keyed table's generations, oldest first: each `ord` with its files' rows (a tiering round's files, one per partition,
/// share an `ord`).
fn generations_of(files: &[DataFile]) -> Vec<(u64, u64)> {
    let mut each: Vec<(u64, u64)> = files.iter().map(|f| (f.ord, f.rows)).collect();
    each.sort_unstable_by_key(|g| g.0);
    let mut gens: Vec<(u64, u64)> = vec![]; // (ord, rows), oldest first
    for (at, n) in each {
        match gens.last_mut() {
            Some((ord, rows)) if *ord == at => *rows += n,
            _ => gens.push((at, n)),
        }
    }
    gens
}

/// From when a keyed table that publishes nothing counts as quiet, if its newest generations form a run of 2 or more
/// (`natural`) of small ones, within `ONE_CLASS` rows together: its files' last change (`TableMeta::moments`, the newest)
/// and `QUIET_MS`. None when it has no moments (an entry not stamped) or no such run. (A small part costs every read a
/// fixed scan and anti join; a big one's cost grows with its rows, so merging it early buys little, and a run of big ones,
/// a nightly batch's, would rewrite its base far more often than the 2x rule does.)
fn quiet_from(m: &TableMeta) -> Option<u64> { quiet_in(m, &generations_of(&m.files)) }

/// `quiet_from`, of the table's generations as `generations_of` gives them.
fn quiet_in(m: &TableMeta, gens: &[(u64, u64)]) -> Option<u64> {
    let last = m.moments.last()?.1;
    let n = natural(gens);
    let rows: u64 = gens[gens.len() - n..].iter().map(|g| g.1).sum();
    (!m.key.is_empty() && m.publish.is_empty() && n >= 2 && rows <= ONE_CLASS).then_some(last + QUIET_MS)
}

/// Does a keyed table that publishes nothing merge now, below 8 generations too? Once its newest generations form a run of
/// 4 (`natural`): each part left costs its reads a scan and an anti join. Or once it is quiet (`quiet_from` at `now`), from
/// a run of 2 small ones. (A published table compacts fully, so it keeps to 8.) `merge` takes it, and a round's brief
/// counts the table untidy for it (`Brief::untidy`).
fn soon(m: &TableMeta, now: u64) -> bool {
    let gens = generations_of(&m.files);
    !m.key.is_empty() && m.publish.is_empty() && (natural(&gens) >= 4 || quiet_in(m, &gens).is_some_and(|at| now >= at))
}

/// How many of the newest `gens` (oldest first, as `generations_of` gives them) form a size-tiered run: going back while
/// each older one is at most twice the rows of everything newer, or it and everything newer stay within `ONE_CLASS`.
/// 0 for no generations.
fn natural(gens: &[(u64, u64)]) -> usize {
    let (mut n, mut rows) = (1, gens.last().map_or(0, |g| g.1));
    while n < gens.len() {
        let g = gens[gens.len() - n - 1].1;
        if g > 2 * rows.max(1) && rows + g > ONE_CLASS {
            break;
        }
        rows += g;
        n += 1;
    }
    n.min(gens.len())
}

/// A keyed table's files to merge next: the newest generations (a tiering round's files, one per
/// partition, share an `ord`), going back while each older one is at most twice the size of
/// everything newer (so a merge rewrites data of similar size, and the big base is only rewritten
/// once the rest reaches half of it), or while they stay under `ONE_CLASS` rows together. A run
/// must be consecutive in `ord`: merging around a generation would let an older version jump over
/// a newer one. At least 2 generations; the newest 8 when sizes are too uneven to form a run.
fn run(files: &[DataFile]) -> Vec<DataFile> {
    let gens = generations_of(files);
    let n = match natural(&gens) {
        n if n >= 2 => n,
        _ => 8.min(gens.len()),
    };
    let from = gens.get(gens.len().saturating_sub(n)).map_or(0, |g| g.0);
    let mut by_age = files.to_vec();
    by_age.order_by_key(|f| f.ord);
    by_age.into_iter().filter(|f| f.ord >= from).collect()
}

/// A small file's size class, each 4× the last (under 4 MB, under 16, under 64). A merge's file
/// moves up a class, so it waits for others of its size instead of being merged again with every
/// new one: merging the newest files into everything before them rewrote a streamed table every
/// minute or so, and every query read it cold from Parquet until the hot columns had it again.
fn class(bytes: u64) -> u32 { (bytes >> 20).max(1).ilog2() / 2 }

/// Swap `old` files for `new` ones; the old ones are deleted after the retention period.
fn replace(meta: &mut TableMeta, old: &[DataFile], new: Vec<DataFile>) {
    meta.files.retain(|f| !old.iter().any(|o| o.path == f.path));
    meta.discard(old);
    meta.files.extend(new.into_iter().map(|f| DataFile { sketch: Default::default(), ..f })); // (rows the table's sketches already saw)
}

/// A lake's tiering rounds: where the next round of jobs starts, the floors seen lately, the orphan sweep's progress, and
/// the tables merged outside the lake's lock now.
#[derive(Default)]
pub struct Rounds {
    next: AtomicUsize,
    floors: std::sync::Mutex<std::collections::VecDeque<(u64, u64)>>,
    swept: std::sync::Mutex<(u64, std::collections::HashMap<String, u64>)>,
    upkeep: std::sync::Mutex<Vec<(String, String)>>, // (I9g: the live own tables, and their folders, the orphan sweep's last hourly turn found: `own_upkeeps` keeps them up outside the lake's lock)
    being_merged: std::sync::Mutex<std::collections::HashSet<String>>, // (`BeingMerged`)
    asked: std::sync::Mutex<std::collections::HashMap<String, u64>>, // (`whole`: the time (ms) another engine's door last asked for each table whole)
}

/// How long after a node's start its first orphan sweep comes (`collect_orphans`). It lists the lake's folders, which a program that
/// opens a lake for a few statements would pay at each open, beside its first statements; what it lets go is a day old anyway.
const FIRST_SWEEP: u64 = 30_000;

/// A node's start: its orphan sweep waits for `FIRST_SWEEP`, and comes hourly from there.
pub(crate) fn sweep_later(lake: &Lake) -> Result<()> {
    lake.state::<Rounds>()?.swept.lock().unwrap().0 = (crate::log::now_ms() + FIRST_SWEEP).saturating_sub(SWEEP_EVERY);
    Ok(())
}

/// How often the orphan sweep takes a turn.
const SWEEP_EVERY: u64 = 3_600_000;

/// How long after a door asks for a table whole (`whole`) its purges run every round (`purge_body`), as a published table's do.
const ASKED_MS: u64 = 10 * 60_000;

impl crate::lake_state::LakeState for Rounds {
    const NAME: &'static str = "tier";
    const ABOUT: &'static str = "its tiering rounds: the next node a job goes to, the floors of the last minutes, what the orphan sweep looked at, and the tables merged outside the lake's lock now";
    fn make() -> Self { Rounds::default() }
}

/// A table `maintain` merges outside the lake's lock (R1b), named in its lake's `Rounds` while this lives
/// (`being_merged`). One compaction step merges at a time (`App::merging`), so a table has one at most.
pub(crate) struct BeingMerged(std::sync::Arc<Rounds>, String);

impl BeingMerged {
    pub(crate) fn of(lake: &Lake, table: &str) -> Result<BeingMerged> {
        let rounds = lake.state::<Rounds>()?;
        rounds.being_merged.lock().unwrap_or_else(std::sync::PoisonError::into_inner).insert(table.to_string());
        Ok(BeingMerged(rounds, table.to_string()))
    }
}

impl Drop for BeingMerged {
    fn drop(&mut self) { self.0.being_merged.lock().unwrap_or_else(std::sync::PoisonError::into_inner).remove(&self.1); }
}

/// The tables `maintain` merges outside the lake's lock now (`BeingMerged`): a purge of one, or a fold of one whose
/// folds shadow its older files (`Brief::shadows`), would change a file its merge read and let the merge go
/// (`Swap::fits`), so a tier step leaves them to its next run (`App::tier_step`).
pub fn being_merged(lake: &Lake) -> Result<std::collections::HashSet<String>> {
    Ok(lake.state::<Rounds>()?.being_merged.lock().unwrap_or_else(std::sync::PoisonError::into_inner).clone())
}

/// Data work the leader deals out. It names its inputs exactly (the table as the leader sees
/// it), so a node whose catalog view lags can't work from an older file list.
#[derive(Serialize, Deserialize)]
pub struct Job {
    table: String,
    meta: TableMeta,
    kind: Kind,
    /// The leader's commit the node that takes it reads first (0: none): an index made just before a REINDEX, which the
    /// files it writes carry.
    #[serde(default, skip_serializing_if = "is_zero")]
    seen: u64,
}

fn is_zero(n: &u64) -> bool { *n == 0 }

impl Job {
    fn new(table: &str, meta: &TableMeta, kind: Kind) -> Job { Job { table: table.into(), meta: meta.clone(), kind, seen: 0 } }

    /// A view's run, for another node to take (`hand`): it names its view, and no table's entry.
    fn view(run: crate::views::Away) -> Job { Job { table: run.view.clone(), meta: TableMeta::default(), kind: Kind::View(run), seen: 0 } }

    /// The view's run it is (`view`), or the tiering job.
    pub fn into_view(self) -> std::result::Result<crate::views::Away, Job> {
        match self.kind {
            Kind::View(run) => Ok(run),
            kind => Err(Job { kind, ..self }),
        }
    }
}

/// What `POST /cluster/job` did: a tiering job's files, a list as every release answers it (`run_job`), or what a view's
/// run appended (`views::taken`).
#[derive(Serialize, Deserialize)]
#[serde(untagged)]
pub enum Done {
    Files(Vec<DataFile>),
    Ran(crate::views::Ran),
}

#[derive(Serialize, Deserialize)]
enum Kind {
    // `rows`: this table's rows in those log segments, as the leader counts them (see `caught_up`)
    Fold { after: u64, upto: u64, rows: u64 }, // log segments (after, upto] -> a file (merge tables: one row per key)
    // small files -> one; `alone`: one file's rows as they lie, for what its table's indexes build now (`reindex`)
    Merge { files: Vec<DataFile>, #[serde(default, skip_serializing_if = "std::ops::Not::not")] alone: bool },
    Compact { upto: u64, rows: u64 },          // files + log up to `upto` -> one row per key
    Squash { files: Vec<DataFile> },           // keyed: a run of newer files -> one (delete markers kept)
    Positions { files: Vec<DataFile>, gone: Vec<DataFile>, after: u64, upto: u64 }, // the places in these files (one partition's) of the old rows `gone` (`{t}$deleted`'s) holds for changes in (after, upto], as a delete file: the files' records with it
    History { files: Vec<DataFile>, from: u64 }, // a keyed table's history files (I2) -> one, the versions whose next came before `from` (ms) left out
    View(crate::views::Away), // a view's run the leader hands another node (`views::taken`, never `run_job`): it appends its rows itself
}

/// Run jobs round-robin on the live nodes (each round starts where the last one stopped, so
/// single jobs rotate too) and collect the files they wrote. A round with a job that failed
/// commits nothing, so what its other jobs wrote goes at once: left to the orphan sweep (a day
/// on), a disk the lake had filled filled again with the files of the rounds that failed on it.
/// (Boxed where it is made: one copy of its body and its drop glue in the program, not one in each codegen unit that awaits it, step 16.)
fn deal<'a>(lake: &'a Lake, jobs: Vec<Job>, nodes: &'a [String], me: &'a str) -> futures::future::BoxFuture<'a, Result<Vec<DataFile>>> {
    deal_in_turn(lake, jobs, nodes, me, usize::MAX)
}

/// `deal`, with at most `a_node` of the jobs on a node at once.
fn deal_in_turn<'a>(lake: &'a Lake, jobs: Vec<Job>, nodes: &'a [String], me: &'a str, a_node: usize) -> futures::future::BoxFuture<'a, Result<Vec<DataFile>>> {
    Box::pin(deal_body(lake, jobs, nodes, me, a_node))
}

/// `deal`'s body, as its box polls it.
async fn deal_body(lake: &Lake, jobs: Vec<Job>, nodes: &[String], me: &str, a_node: usize) -> Result<Vec<DataFile>> {
    let rounds = lake.state::<Rounds>()?;
    // (a `Positions` job hands its files back with a delete file more: never theirs to delete)
    let given: std::collections::HashSet<String> = jobs.iter().flat_map(|j| match &j.kind {
        Kind::Merge { files, .. } | Kind::Squash { files } | Kind::Positions { files, .. } | Kind::History { files, .. } => files.iter().flat_map(paths).collect(),
        Kind::Fold { .. } | Kind::Compact { .. } | Kind::View(_) => vec![],
    }).collect();
    let runs = jobs.into_iter().map(|job| {
        let node = &nodes[rounds.next.fetch_add(1, Relaxed) % nodes.len()];
        async move {
            // (a member counted live that is gone since: its job runs here, as nothing it wrote there was handed back; what it
            // did write, the orphan sweep takes)
            if node != me {
                if let Some(files) = on(lake, node, &job, &[]).await? {
                    return Ok(files);
                }
            }
            run_job(lake, job, &crate::auth::Principal::node().scope).await // (the node's own work: a tiering round's)
        }
    });
    // (any `nodes.len()` jobs in a row are on as many nodes)
    let ran: Vec<Result<Vec<DataFile>>> = futures::stream::iter(runs).buffered(nodes.len().saturating_mul(a_node)).collect().await;
    let (written, failed): (Vec<_>, Vec<_>) = ran.into_iter().partition(|r| r.is_ok());
    let written: Vec<DataFile> = written.into_iter().flat_map(Result::unwrap).collect();
    if let Some(Err(e)) = failed.into_iter().next() {
        delete_all(lake, written.iter().flat_map(paths).filter(|p| !given.contains(p)).collect()).await;
        return Err(e);
    }
    Ok(written)
}

/// `job` done on `node` (`POST /cluster/job`), its answer read as `T`. None when the node didn't take it (`replied`): the
/// caller does it elsewhere.
async fn on<T: serde::de::DeserializeOwned>(lake: &Lake, node: &str, job: &Job, passed: &[u16]) -> Result<Option<T>> {
    match replied(lake, node, crate::calls::Call::json("/cluster/job", job)?, passed).await? {
        Some(r) => Ok(Some(r.json().await?)),
        None => Ok(None),
    }
}

/// A job's `call` to `node`, answered. None when the node isn't reached (a member counted live that is gone since, killed
/// or no longer answering, until its lease runs out) or answers one of the statuses `passed` (it didn't take the job).
async fn replied(lake: &Lake, node: &str, call: crate::calls::Call, passed: &[u16]) -> Result<Option<crate::calls::Reply>> {
    match crate::calls::call(&lake.node, node, call).await {
        Err(e) if lake.node.dial.unreached(&e) => Ok(None),
        r => {
            let r = r?;
            if passed.contains(&r.status) {
                return Ok(None);
            }
            anyhow::ensure!(r.ok(), "job on {node}: {}", r.text().await?);
            Ok(Some(r))
        }
    }
}

/// A view's run handed to `node` (`views::placed`): what it did, or None when it didn't take it: not reached, busy or
/// behind (53300: 429), stopping or catching up (503). It takes the answer framed (`framed`), and reads it by what the
/// answer says it is: framed, or JSON (a member that doesn't frame it, or a refusal).
pub async fn hand(lake: &Lake, node: &str, run: crate::views::Away) -> Result<Option<crate::views::Ran>> {
    let call = crate::calls::Call::json("/cluster/job", &Job::view(run))?.header("accept", crate::request_body::CONTENT_TYPE);
    let Some(r) = replied(lake, node, call, &[429, 503]).await? else { return Ok(None) };
    match r.headers.get("content-type").is_some_and(|t| t.as_bytes() == crate::request_body::CONTENT_TYPE.as_bytes()) {
        true => read_framed(r.bytes().await?).map(Some),
        false => r.json().await.map(Some),
    }
}

/// A view run's answer (`peers::job`) for a caller that takes it framed (`hand`): its JSON with its change's streams taken
/// out (`rerun::Changed::streams`), then those streams as they are, in `request_body`'s layout. No base64 and no JSON over
/// its rows: a split run's member hands its parts on as they came.
#[cfg(feature = "doors")]
pub fn framed(mut ran: crate::views::Ran) -> Result<bytes::Bytes> {
    let streams = ran.changed.as_mut().map(crate::rerun::Changed::streams).unwrap_or_default();
    Ok(crate::request_body::write(&serde_json::to_vec(&ran)?, &streams))
}

/// A framed answer (`framed`) read: its change's streams are slices of `body`, not copies.
pub fn read_framed(body: bytes::Bytes) -> Result<crate::views::Ran> {
    let (head, streams) = crate::request_body::read(&body)?;
    let mut ran: crate::views::Ran = serde_json::from_slice(head)?;
    let mut streams = streams.into_iter().map(|s| body.slice_ref(s));
    if let Some(changed) = ran.changed.as_mut() {
        changed.refill(&mut streams)?;
    }
    anyhow::ensure!(streams.next().is_none(), "a view run's answer came with more rows than its change has");
    Ok(ran)
}

/// Do one job here; returns the Parquet files written.
pub async fn run_job(lake: &Lake, Job { table, meta, kind, seen }: Job, scope: &crate::rights::Scope) -> Result<Vec<DataFile>> {
    if seen > 0 {
        crate::write::holds(lake, seen, std::time::Duration::from_secs(5)).await; // (else it runs anyway: `reindex` looks at its files again)
    }
    let meta = crate::sys::with_sys(&meta); // (files carry every row's system columns)
    // A job holds its rows and the Parquet file it is writing, so what a node runs at once is
    // bounded by the data behind them, not by their number: small merges go side by side, big
    // ones take turns (however many the leader deals out — it waits for them all anyway). Twice:
    // a quarter of the node's memory for queries (its own PONDRA_MEMORY_GB where it has one), and
    // of the process's, which every node in it shares (a folder's databases: 11-10 audit L2).
    // Taken in that order by every job, so no two wait on each other.
    static SLOTS: std::sync::OnceLock<tokio::sync::Semaphore> = std::sync::OnceLock::new();
    let quarter = |memory: usize| (memory / 4 >> 20).max(256);
    let (node, process) = (quarter(crate::store::node_memory(&lake.node)), quarter(crate::store::memory_limit()));
    let slots = [(lake.node.jobs.get_or_init(|| tokio::sync::Semaphore::new(node)), node), (SLOTS.get_or_init(|| tokio::sync::Semaphore::new(process)), process)];
    let mb = |files: &[DataFile]| (files.iter().map(|f| f.bytes).sum::<u64>() >> 20) as usize;
    let takes = match &kind {
        Kind::Merge { files, .. } | Kind::Squash { files } | Kind::Positions { files, .. } | Kind::History { files, .. } => mb(files),
        Kind::Compact { .. } => mb(&meta.files),
        Kind::Fold { .. } => 32,
        Kind::View(run) => anyhow::bail!("{}'s run is a view's: POST /cluster/job runs it (views::taken)", run.view),
    };
    let _node = slots[0].0.acquire_many(takes.clamp(1, slots[0].1) as u32).await?;
    let _process = slots[1].0.acquire_many(takes.clamp(1, slots[1].1) as u32).await?;
    // (Clustered append tables get what keyed tables get for their key: small row groups, bloom filters.)
    // A keyed table's first file has nothing older to shadow: it drops delete markers (and expired
    // rows, and a view's emptied groups) like a full compaction, and is as complete as one. Only
    // the round's first job writes it: the others' older rows are in that file (invariant 93).
    let first = !meta.key.is_empty() && meta.files.is_empty() && matches!(kind, Kind::Fold { after, .. } if after == meta.tiered);
    let (keys, whole) = (file_keys(&meta).to_vec(), first || matches!(kind, Kind::Compact { .. }));
    // (and only in a lake at the format a node from before refuses: the round that set `past_from` moved it there)
    let past = keeps_past(&meta) && crate::format::of(&lake.cat).await?.format >= crate::format::HISTORY;
    match kind {
        Kind::Fold { after, upto, rows } if as_they_lie(&meta) => {
            caught_up(lake, &table, after, upto, rows).await?;
            logged_file(lake, lake, &table, &meta, after, upto).await
        }
        Kind::Fold { after, upto, rows } if meta.key.is_empty() => {
            caught_up(lake, &table, after, upto, rows).await?;
            let rows = crate::query::tail_of(lake, &table, after, Some(upto), false, true, false).await?;
            write_parts(lake, &table, &meta, in_order(&meta, rows).await?, &keys, upto, false).await
        }
        // Keyed tables: one row per key for this range of the log, delete markers included (they
        // still have to shadow what older files hold for that key).
        Kind::Fold { after, upto, rows } => {
            caught_up(lake, &table, after, upto, rows).await?;
            let part = { let mut entry = meta.clone(); entry.files = vec![]; entry.tiered = after; entry };
            keyed_files(lake, lake, &table, &part, upto, upto, whole, !first, past, scope).await
        }
        Kind::Compact { upto, rows } => {
            anyhow::ensure!(!meta.key.is_empty(), "only keyed tables have versions to compact");
            caught_up(lake, &table, meta.tiered, upto, rows).await?;
            keyed_files(lake, lake, &table, &meta, upto, upto, whole, false, past, scope).await
        }
        // Newer versions of some keys: one row per key over just these files, delete markers kept
        // (they still shadow the older files left out), as new as the newest of them.
        Kind::Squash { files } => {
            let ord = files.iter().map(|f| f.ord).max().unwrap_or(0);
            let part = { let mut entry = meta.clone(); entry.files = files; entry };
            keyed_files(lake, lake, &table, &part, meta.tiered, ord, whole, true, past, scope).await
        }
        // The places of the old versions these files hold, in one delete file.
        Kind::Positions { files, gone, after, upto } => {
            let mut dead = dead(lake, &gone, after, upto).await?;
            dead.sort_unstable();
            let dead = crate::old_rows::OldRows::of(dead);
            let (mut rows, mut found) = (vec![], vec![]);
            for f in files {
                let at = positions_of(lake, &meta, &f, &dead).await?;
                rows.extend(at.iter().map(|p| (lake.full(&f.path), *p)));
                found.push((f, at.len() as u64));
            }
            if rows.is_empty() {
                return Ok(vec![]);
            }
            let (path, n, bytes) = write_positions(lake, meta.folder(&table), rows).await?;
            Ok(found.into_iter().filter(|(_, k)| *k > 0).map(|(mut f, k)| {
                f.deletes.push(crate::scan::Delete::Positions { path: path.clone(), file: lake.full(&f.path), rows: n, bytes });
                f.deleted += k;
                f
            }).collect())
        }
        // A keyed table's history files merged (I2), each version as it was, but those past the table's retention: sorted
        // by key and `_ord`, as `AT` reads them.
        Kind::View(_) => anyhow::bail!("a view's run is never a tiering job's"), // (refused before its slots: `takes`)
        Kind::History { files, from } => {
            let session = lake.session();
            let df = crate::query::files_once(lake, &session, &files.iter().collect::<Vec<_>>(), &meta, &history_schema(&meta)?).await?;
            let order = meta.key.iter().map(|k| datafusion::prelude::ident(k).sort(true, false)).chain([datafusion::prelude::ident("_ord").sort(true, false)]);
            let rows = kept_since(&df.sort(order.collect())?.collect().await?, from)?;
            let ord = files.iter().map(|f| f.ord).max().unwrap_or(0);
            let until = dead_until(&rows)?;
            Ok(write_file(lake, &table, &rows, &keys).await?.map(|h| DataFile { ord, until, ..h }).into_iter().collect())
        }
        Kind::Merge { files, alone } => {
            let schema = meta.schema()?;
            let session = lake.session();
            let read = || async { crate::query::files_once(lake, &session, &files.iter().collect::<Vec<_>>(), &meta, &schema).await };
            let rows = match alone || meta.cluster.is_empty() {
                false if meta.cluster.len() > 1 => {
                    let rows = crate::hilbert::ordered(read().await?.collect().await?, &meta.cluster, &meta.key)?; // (what a merge takes fits: MERGE_BYTES)
                    let stream = futures::stream::iter(rows.into_iter().map(Ok));
                    Box::pin(datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(schema.clone(), stream))
                }
                false => clustered(&meta, read().await?)?.execute_stream().await?,
                // One file after another, each in one partition: files that each held a narrow
                // range of a key (data that arrived in order) merge into one that still does.
                // (Several files in one read come in whatever order they're listed.)
                true => {
                    let (ctx, s, lake, m) = (lake.session_with(1), schema.clone(), lake.arc(), std::sync::Arc::new(meta.clone()));
                    let each = futures::stream::iter(files.clone()).then(move |f| {
                        let (ctx, s, lake, m) = (ctx.clone(), s.clone(), lake.clone(), m.clone());
                        async move {
                            let rows = crate::query::files_once(&lake, &ctx, &[&f], &m, &s).await.map_err(|e| datafusion::error::DataFusionError::External(e.into()))?;
                            rows.execute_stream().await
                        }
                    });
                    Box::pin(datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(schema.clone(), futures::TryStreamExt::try_flatten(each)))
                }
            };
            let (ord, part, spec) = (files.iter().map(|f| f.ord).max().unwrap_or(0), files[0].part.clone(), files[0].spec);
            if alone {
                // (one file for one, whatever its size: its rows, their order and its place in the table are its own, invariant 603)
                let (now, whole) = (lake.cat.get::<TableMeta>(&table_key(&table)).await?, files[0].whole);
                let copy = write_until(lake, &table, now.as_ref(), own_rows(rows).boxed(), (usize::MAX, usize::MAX), &keys, &Default::default(), Default::default()).await?;
                return Ok(copy.into_iter().map(|f| DataFile { ord, whole, part: part.clone(), spec, ..f }).collect());
            }
            // (files split by an earlier spec are split again by the table's own as they merge: ALTER TABLE … SET
            // (partition_by = …) moves the small ones over this way, and the others prune by their own spec)
            let respec = spec != meta.spec;
            let mut merged = write_stream(lake, &table, own_rows(rows), 4_000_000, &keys, meta.partition.as_deref().filter(|_| respec)).await?;
            merged.iter_mut().for_each(|f| match respec {
                true => (f.ord, f.spec) = (ord, meta.spec),
                false => (f.ord, f.part, f.spec) = (ord, part.clone(), spec),
            });
            Ok(merged)
        }
    }
}

/// A keyed table's rows (its files' and its log's up to `upto`) as files of `to`'s: one row a key, and, where `past`, the versions
/// let go as a history file. `from` reads them and `to` writes them (a branch's REFRESH folds its base's rows into its own files).
/// An upsert table's are parted in one pass (`by_key`); any other keyed table's are its latest rows (`latest_files`).
#[allow(clippy::too_many_arguments)]
async fn keyed_files(from: &Lake, to: &Lake, table: &str, meta: &TableMeta, upto: u64, ord: u64, whole: bool, keep_deleted: bool, past: bool, scope: &crate::rights::Scope) -> Result<Vec<DataFile>> {
    if !upsert(meta) {
        return latest_files(from, to, table, meta, upto, ord, whole, keep_deleted, scope).await;
    }
    anyhow::ensure!(!past || meta.columns().any(|(c, _)| c == crate::text::UPDATED), "{table}: its versions need their system columns");
    if upto <= meta.tiered && !meta.files.is_empty() && meta.cluster.is_empty() && keys_in_order(meta)? {
        match by_key_files(from, to, table, meta, upto, ord, whole, keep_deleted, past, scope, true).await {
            // (the files aren't in key order as they stand, or the pool has no room for a batch of each: sorted instead, which spills)
            Err(e) if e.is::<OutOfOrder>() || crate::query::exhausted(&e) => {}
            done => return done,
        }
    }
    by_key_files(from, to, table, meta, upto, ord, whole, keep_deleted, past, scope, false).await
}

/// Whether a keyed table's key sorts as its files are sorted by it: a key of a type whose order is not its value's (`sql_order::keyed`:
/// an interval, a list, a jsonb) cannot be merged by its files' order, so its rows are sorted.
fn keys_in_order(meta: &TableMeta) -> Result<bool> {
    let schema = meta.read_schema()?;
    Ok(meta.key.iter().all(|k| schema.field_with_name(k).is_ok_and(|f| !crate::sql_order::keyed(f))))
}

/// An upsert table's rows as its files (`keyed_files`): `as_filed` reads its files as they stand (`files_in_key_order`), else its log
/// and files are sorted. Without a cluster column or a partition the rows are written as they are parted (`write_both`); with one,
/// they are collected, and each file is sorted by the table's own order (`in_order`).
#[allow(clippy::too_many_arguments)]
async fn by_key_files(from: &Lake, to: &Lake, table: &str, meta: &TableMeta, upto: u64, ord: u64, whole: bool, keep_deleted: bool, past: bool, scope: &crate::rights::Scope, as_filed: bool) -> Result<Vec<DataFile>> {
    let by = Parting { key: meta.key.clone(), columns: meta.columns().map(|(c, _)| c.to_string()).collect(), collapse: upto > meta.tiered, past };
    let rows = in_key_order(from, table, meta, upto, keep_deleted, scope, as_filed).await?;
    let now = to.cat.get::<TableMeta>(&table_key(table)).await?;
    let keys = file_keys(meta);
    if meta.cluster.is_empty() && meta.partition.is_none() {
        return write_both(to, table, now.as_ref(), meta, rows, by, ord, whole, keys).await;
    }
    let pairs: Vec<(RecordBatch, Option<RecordBatch>)> = parted(rows, by).try_collect().await?;
    let (mut stays, mut goes, mut until) = (vec![], vec![], 0);
    for (stay, go) in pairs {
        stays.push(stay);
        if let Some(go) = go {
            until = until.max(dead_until(std::slice::from_ref(&go))?);
            goes.push(go);
        }
    }
    let put = Putting::new(to);
    put.add(write_parts(to, table, meta, in_order(meta, stays).await?, keys, ord, whole).await?);
    if !goes.is_empty() {
        put.add(write_file(to, table, &goes, keys).await?.map(|h| DataFile { ord, until: until.max(1), ..h }));
    }
    Ok(put.kept())
}

/// An upsert table's rows up to `upto` in the order of its key, then of their place (`_ord`), each with whether it may stay
/// (`__stays`). `as_filed`: its files, read as they stand and merged by key (`files_in_key_order`); else its rows as `raw` has them,
/// sorted.
async fn in_key_order(lake: &Lake, table: &str, meta: &TableMeta, upto: u64, keep_deleted: bool, scope: &crate::rights::Scope, as_filed: bool) -> Result<SendableRecordBatchStream> {
    if as_filed {
        return files_in_key_order(lake, meta, keep_deleted).await;
    }
    let ctx = lake.session();
    let rows = stays_of(raw(lake, &ctx, table, meta, Some(upto), false, scope).await?, meta, keep_deleted)?;
    let order = meta.key.iter().map(|k| datafusion::prelude::ident(k).sort(true, false)).chain([datafusion::prelude::ident("_ord").sort(true, false)]);
    Ok(rows.sort(order.collect())?.execute_stream().await?)
}

/// An upsert table's files, oldest first, each read on its own and merged by key. Each file is in key order (`keyed_files` wrote it
/// so), so the merge needs no sort; keys that two files hold come out oldest file first (the merge's ties), which `parted` checks.
async fn files_in_key_order(lake: &Lake, meta: &TableMeta, keep_deleted: bool) -> Result<SendableRecordBatchStream> {
    let (ctx, schema) = (lake.session_with(1), meta.read_schema()?);
    let mut files: Vec<&DataFile> = meta.files.iter().collect();
    files.order_by_key(|f| f.ord);
    let mut each = vec![];
    for f in files {
        let df = crate::query::files_once(lake, &ctx, &[f], meta, &schema).await?.with_column("_ord", datafusion::prelude::lit(crate::log::ord(f.ord, 0)))?;
        each.push(stays_of(df, meta, keep_deleted)?.execute_stream().await?);
    }
    // (each file is read ahead while the merge takes the last one's rows, where the node has cores to spare: invariant 488)
    if crate::pace::partitions(lake.partitions()) > 1 {
        each = each.into_iter().map(|s| datafusion::physical_plan::common::spawn_buffered(s, 1)).collect();
    }
    let of = each.first().context("a file to merge")?.schema();
    let mut sort = vec![];
    for k in &meta.key {
        let expr = datafusion::physical_expr::expressions::col(k, &of)?;
        sort.push(datafusion::physical_expr::PhysicalSortExpr::new(expr, datafusion::arrow::compute::SortOptions { descending: false, nulls_first: false }));
    }
    let by = datafusion::physical_expr::LexOrdering::new(sort).context("a key")?;
    let rows = datafusion::physical_plan::sorts::streaming_merge::StreamingMergeBuilder::new()
        .with_streams(each)
        .with_schema(of)
        .with_expressions(&by)
        .with_metrics(datafusion::physical_plan::metrics::BaselineMetrics::new(&datafusion::physical_plan::metrics::ExecutionPlanMetricsSet::new(), 0))
        .with_batch_size(ctx.copied_config().batch_size())
        .with_reservation(MemoryConsumer::new("keyed merge").register(&ctx.runtime_env().memory_pool))
        .with_round_robin_tie_breaker(false)
        .build()?;
    Ok(own_rows(rows))
}

/// `df` with `__stays`: a row stays where `query::live` keeps it (NULL counts as not), or everywhere where delete markers are kept.
fn stays_of(df: DataFrame, meta: &TableMeta, keep_deleted: bool) -> Result<DataFrame> {
    let cond = crate::query::live(meta).strip_prefix(" WHERE ").map(str::to_string);
    let stays = match (keep_deleted, cond) {
        (false, Some(cond)) => df.parse_sql_expr(&cond)?,
        _ => datafusion::prelude::lit(true),
    };
    Ok(df.with_column(crate::by_key::STAYS, stays)?)
}

/// A keyed table's rows, parted as they come (`by_key::parted`), each part written to its file as it grows: the rows that stay to
/// the table's file, those let go to its history. Both are put once both are whole, one after the other into one `Putting`, so a put
/// that fails lets the other go. A stream that fails drops both: nothing is put, and an upload under way is aborted.
#[allow(clippy::too_many_arguments)]
async fn write_both(to: &Lake, table: &str, now: Option<&TableMeta>, meta: &TableMeta, rows: SendableRecordBatchStream, by: Parting, ord: u64, whole: bool, keys: &[String]) -> Result<Vec<DataFile>> {
    let mut parts = std::pin::pin!(parted(rows, by));
    let (mut stays, mut goes, mut until) = (None::<Encoding>, None::<Encoding>, 0u64);
    let mut next = parts.next().await.transpose()?;
    while let Some((stay, go)) = next {
        if let Some(go) = &go {
            until = until.max(dead_until(std::slice::from_ref(go))?);
        }
        // (the rows after these are worked out while these are encoded)
        let write = async { futures::join!(more(to, table, now, stays.take(), Some(stay), keys), more(to, table, now, goes.take(), go, keys)) };
        let ((s, g), came) = futures::join!(write, parts.next());
        (stays, goes, next) = (s?, g?, came.transpose()?);
    }
    let put = Putting::new(to);
    if let Some(file) = stays {
        put.add([DataFile { ord, whole, spec: meta.spec, ..file.put(to, table, now).await? }]);
    }
    if let Some(file) = goes {
        put.add([DataFile { ord, until: until.max(1), ..file.put(to, table, now).await? }]);
    }
    Ok(put.kept())
}

/// `b` written into `file` (opened at its first row, as `write_until` opens one), and sent on as the file grows (`Encoding::send`).
async fn more(lake: &Lake, table: &str, meta: Option<&TableMeta>, file: Option<Encoding>, b: Option<RecordBatch>, keys: &[String]) -> Result<Option<Encoding>> {
    let Some(b) = b.filter(|b| b.num_rows() > 0) else { return Ok(file) };
    let mut file = match file {
        Some(file) => file,
        None => {
            let hot = crate::hot::of(lake).keeping(lake, meta.map_or(table, |m| m.folder(table)), &b.schema());
            let indexed = crate::index::built(lake, table).await?;
            Encoding::new(meta, &b, keys, hot, &indexed)?
        }
    };
    let mut file = blocking(move || file.write(std::slice::from_ref(&b), false).map(|_| file)).await?;
    file.send(lake, table, meta).await?;
    Ok(Some(file))
}

/// A keyed table that isn't an upsert one (a merge's or an order's): its latest row of each key (`latest_frame`), as files of `to`'s.
/// Without a cluster column or a partition its rows stream to the files as the query makes them.
#[allow(clippy::too_many_arguments)]
async fn latest_files(from: &Lake, to: &Lake, table: &str, meta: &TableMeta, upto: u64, ord: u64, whole: bool, keep_deleted: bool, scope: &crate::rights::Scope) -> Result<Vec<DataFile>> {
    let keys = file_keys(meta);
    let (_ctx, df) = latest_frame(from, table, meta, upto, keep_deleted, scope).await?;
    if meta.cluster.is_empty() && meta.partition.is_none() {
        let now = to.cat.get::<TableMeta>(&table_key(table)).await?;
        let rows = df.execute_stream().await?.boxed();
        let files = write_until(to, table, now.as_ref(), rows, (usize::MAX, usize::MAX), keys, &Default::default(), None).await?;
        return Ok(files.into_iter().map(|f| DataFile { ord, whole, spec: meta.spec, ..f }).collect());
    }
    let rows = in_order(meta, df.collect().await?).await?;
    write_parts(to, table, meta, rows, keys, ord, whole).await
}

/// The latest row of each key of `meta`'s files and the log up to `upto` (`latest_sql`), as a frame and the session it is made in.
async fn latest_frame(lake: &Lake, table: &str, meta: &TableMeta, upto: u64, keep_deleted: bool, scope: &crate::rights::Scope) -> Result<(SessionContext, DataFrame)> {
    let ctx = lake.session();
    ctx.register_table("__raw", raw(lake, &ctx, table, meta, Some(upto), false, scope).await?.into_view())?;
    let df = ctx.sql(&latest_sql(meta, "__raw", true, keep_deleted)).await?;
    Ok((ctx, df))
}

/// A keyed table's history files as they are written (`by_key::parted`'s `goes`): its columns, each row's `_ord`, `_dead_at` and `_dead_in`.
pub(crate) fn history_schema(meta: &TableMeta) -> Result<datafusion::arrow::datatypes::SchemaRef> {
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    let mut fields: Vec<FieldRef> = meta.schema()?.fields().iter().cloned().collect();
    fields.push(std::sync::Arc::new(Field::new("_ord", DataType::UInt64, true)));
    fields.push(std::sync::Arc::new(Field::new("_dead_at", crate::sys::time(), true)));
    fields.push(std::sync::Arc::new(Field::new("_dead_in", DataType::Int64, true)));
    Ok(std::sync::Arc::new(Schema::new(fields)))
}

/// History rows whose next version came at `from` (ms) or after: the rest left the past.
fn kept_since(rows: &[RecordBatch], from: u64) -> Result<Vec<RecordBatch>> {
    use datafusion::arrow::{array::Int64Array, compute::kernels::cmp::gt_eq, datatypes::DataType};
    rows.iter().filter(|b| b.num_rows() > 0).map(|b| {
        let at = datafusion::arrow::compute::cast(b.column_by_name("_dead_at").context("history rows carry _dead_at")?, &crate::sys::time())?;
        let at = datafusion::arrow::compute::cast(&at, &DataType::Int64)?;
        Ok(datafusion::arrow::compute::filter_record_batch(b, &gt_eq(&at, &Int64Array::new_scalar(from as i64 * 1000))?)?)
    }).filter(|b| !b.as_ref().is_ok_and(|b| b.num_rows() == 0)).collect()
}

/// The time (ms) the last of these history rows leaves the past: the latest `_dead_at` (0 when there are none).
fn dead_until(rows: &[RecordBatch]) -> Result<u64> {
    use datafusion::arrow::{array::AsArray, datatypes::TimestampMicrosecondType};
    let mut until = 0;
    for b in rows {
        let c = b.column_by_name("_dead_at").context("history rows carry _dead_at")?;
        let c = datafusion::arrow::compute::cast(c, &crate::sys::time())?;
        until = until.max(datafusion::arrow::compute::max(c.as_primitive::<TimestampMicrosecondType>()).unwrap_or(0).max(0) as u64 / 1000);
    }
    Ok(until)
}

/// A job's rows as files, one a partition.
async fn write_parts(lake: &Lake, table: &str, meta: &TableMeta, batches: Vec<RecordBatch>, keys: &[String], ord: u64, whole: bool) -> Result<Vec<DataFile>> {
    let parts = match &meta.partition {
        Some(spec) => crate::partition::split(spec, held(Some(meta), batches)?)?,
        None => vec![(String::new(), batches)],
    };
    let mut files = vec![];
    for (part, batches) in parts {
        if let Some(f) = write_file(lake, table, &batches, keys).await? {
            files.push(DataFile { ord, whole, part, spec: meta.spec, ..f });
        }
    }
    Ok(files)
}

/// What a fold job of `from`'s log segments (after, upto] writes, written as files of `to`: a
/// branch's REFRESH takes its base's rows not yet in files so (`branch::refresh`), with their
/// system columns; a keyed table's one row per key, delete markers kept.
pub async fn fold_into(from: &Lake, to: &Lake, table: &str, meta: &TableMeta, after: u64, upto: u64, scope: &crate::rights::Scope) -> Result<Vec<DataFile>> {
    let meta = crate::sys::with_sys(meta);
    if as_they_lie(&meta) {
        return logged_file(from, to, table, &meta, after, upto).await;
    }
    if meta.key.is_empty() {
        let rows = in_order(&meta, crate::query::tail_of(from, table, after, Some(upto), false, true, false).await?).await?;
        return write_parts(to, table, &meta, rows, file_keys(&meta), upto, false).await;
    }
    let part = { let mut entry = meta.clone(); entry.files = vec![]; entry.tiered = after; entry };
    keyed_files(from, to, table, &part, upto, upto, false, true, false, scope).await
}

/// Do a table's files keep its rows as they lie in the log: an append table's, in no order of its own and one partition?
fn as_they_lie(meta: &TableMeta) -> bool { meta.key.is_empty() && meta.cluster.is_empty() && meta.partition.is_none() }

/// The rows of `from`'s log (after, upto] as a file of `to`'s, for a table whose files keep them `as_they_lie`: written as they
/// are read (`query::tail_stream`), so a fold holds a slice of its rows and not the four million it may take (`FOLD_ROWS`).
async fn logged_file(from: &Lake, to: &Lake, table: &str, meta: &TableMeta, after: u64, upto: u64) -> Result<Vec<DataFile>> {
    let rows = crate::query::tail_stream(from, table, after, upto).await?;
    let now = to.cat.get::<TableMeta>(&table_key(table)).await?;
    let files = write_until(to, table, now.as_ref(), rows, (usize::MAX, usize::MAX), &[], &Default::default(), None).await?;
    Ok(files.into_iter().map(|f| DataFile { ord: upto, spec: meta.spec, ..f }).collect())
}

/// The columns a table's files are cut and filtered by: its key, else its cluster columns, so each file gets small row
/// groups and bloom filters for them (`write_file`'s `keys`).
pub(crate) fn file_keys(meta: &TableMeta) -> &[String] {
    if meta.key.is_empty() { &meta.cluster } else { &meta.key }
}

/// Append tables with `cluster_by`: every file's rows sorted by that column (folds and merges
/// alike), so each row group covers a narrow range of it and a filter on it skips the rest by
/// min/max statistics and bloom filters — in Pondra and in any engine reading the Parquet. (Two
/// or more columns: along a Hilbert curve through them, `hilbert.rs`.)
fn clustered(meta: &TableMeta, df: datafusion::prelude::DataFrame) -> Result<datafusion::prelude::DataFrame> {
    if meta.cluster.is_empty() {
        return Ok(df);
    }
    Ok(df.sort(meta.cluster.iter().map(|c| datafusion::prelude::ident(c).sort(true, false)).collect())?)
}

/// `rows`, held in memory, in the order the table's files keep (`hilbert::ordered`), on a blocking thread.
async fn in_order(meta: &TableMeta, rows: Vec<RecordBatch>) -> Result<Vec<RecordBatch>> { ordered(meta.cluster.clone(), meta.key.clone(), rows).await }

/// `in_order`, of a table clustered by `cluster` with the key `key`.
async fn ordered(cluster: Vec<String>, key: Vec<String>, rows: Vec<RecordBatch>) -> Result<Vec<RecordBatch>> {
    match cluster.is_empty() || rows.is_empty() {
        true => Ok(rows),
        false => blocking(move || crate::hilbert::ordered(rows, &cluster, &key)).await,
    }
}

/// Wait until this node sees log segment `upto` (a follower's view may lag the leader a bit),
/// then check it sees exactly the rows the leader counted in (after, upto]. Never work from
/// less: a missing segment would mean missing rows (the job fails; the next round retries).
async fn caught_up(lake: &Lake, table: &str, after: u64, upto: u64, rows: u64) -> Result<()> {
    if upto <= after {
        return Ok(()); // no log to read (a compaction of the files alone)
    }
    let mut hwm = lake.hwm.subscribe();
    tokio::time::timeout(std::time::Duration::from_secs(30), hwm.wait_for(|h| *h >= upto)).await.context("this node is behind the leader")??;
    anyhow::ensure!(lake.cat.get::<Segment>(&seg_key(upto)).await?.is_some(), "segment {upto} isn't visible here yet");
    let here = backlog(lake, after, Some(upto)).await?.get(table).copied().unwrap_or(0);
    anyhow::ensure!(here == rows, "{table}: {here} rows in log segments {after}..={upto} here, {rows} on the leader");
    Ok(())
}

/// What a tiering round needs of one table (`App::tier_step`, `App::compact_step`), and its sizes, which `/metrics` adds up
/// (`prometheus::render`), kept from round to round.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Brief {
    /// The log segment it is tiered to (`TableMeta::tiered`): the oldest of them is where the round reads the log from.
    pub tiered: u64,
    /// Files to merge or seal: 8 or more, a keyed table's run of 4 generations or a quiet one's run of 2 small ones
    /// (`soon`), or one that is a tenth or more deleted rows (`maintain` rewrites them; a round's compaction step maintains
    /// only these).
    pub untidy: bool,
    /// Its folds put positions in its older files (`TableMeta::shadows`: an upsert table others read): a fold landing while
    /// it merges outside the lake's lock lets the merge go (`being_merged`).
    pub shadows: bool,
    /// An append table whose rows changed (`TableMeta::changed`): its changed rows may wait in its files, from the
    /// commits after `purged` (`purge` says whether it's time), and its purges settle (`tier::settle`): the first lets go
    /// once the second is `retain_ms` old (`settles`: the second's time), and `{t}$deleted`'s files the first covered go
    /// once the table's retention has passed since it (`kept_until`), its past then kept from them on.
    pub changed: bool,
    pub purged: u64,
    pub settles: Option<u64>,
    pub kept_until: Option<u64>,
    /// Its Parquet files: those its entry lists, and those in its manifests (`TableMeta::sealed`).
    pub inline: u64,
    pub sealed: u64,
    /// The rows and bytes in all of them.
    pub rows: u64,
    pub bytes: u64,
    /// Of the rows in the files its entry lists, those deleted by position (`DataFile::deleted`): a merge takes them out
    /// of a file a tenth deleted (`mostly_deleted`), so under steady changes they stay bounded.
    pub deleted: u64,
    /// The size of its entry: what every commit to it writes.
    pub entry: u64,
    /// When the oldest of its replaced files was let go (`TableMeta::garbage`, `garbage_deletes`): retention reads the
    /// entry once that is past the grace (`expire`), and no other.
    pub garbage: Option<u64>,
    /// It shares a folder with a clone (`TableMeta::shares`): files there go only by the orphan sweep.
    pub shares: bool,
    /// When the first of a keyed table's history files leaves its past (`TableMeta::versions`): `maintain` lets it go
    /// then, written to or not.
    pub past_until: Option<u64>,
    /// When a keyed table counts as quiet, its newest run then merged from 2 generations (`quiet_from`): the round's
    /// compaction step maintains it then, written to or not, as it does `past_until`.
    pub quiet_from: Option<u64>,
}

impl Brief {
    pub fn of(m: &TableMeta) -> Brief {
        let heavy = m.files.iter().any(|f| f.deleted > 0 && f.deleted * 10 >= f.rows);
        let (sealed, rows, bytes) = m.sealed.as_ref().map_or((0, 0, 0), |s| (s.files, s.rows, s.bytes));
        Brief {
            tiered: m.tiered,
            untidy: m.files.len() >= 8 || heavy || unchecked(m) || history_untidy(m) || soon(m, crate::log::now_ms()),
            shadows: m.shadows,
            changed: m.changed && m.key.is_empty(),
            purged: m.purged(),
            settles: m.purges.get(1).map(|p| p.1),
            kept_until: m.purges.first().map(|p| p.1 + m.retention_secs.map_or(crate::ddl::KEEP_MS, |s| s * 1000)),
            inline: m.files.len() as u64,
            sealed,
            rows: rows + m.files.iter().map(|f| f.rows).sum::<u64>(),
            bytes: bytes + m.files.iter().map(|f| f.bytes).sum::<u64>(),
            deleted: m.files.iter().map(|f| f.deleted).sum(),
            entry: json(m).len() as u64,
            garbage: m.garbage.iter().chain(&m.garbage_deletes).map(|(_, ts)| *ts).min(),
            shares: !m.shares.is_empty(),
            past_until: m.versions.iter().map(|f| f.until + keep_ms(m)).min(),
            quiet_from: quiet_from(m),
        }
    }
}

/// The `/metrics` lines of the tables' files (inline, sealed), rows, bytes, entry bytes and rows deleted by position
/// (`prometheus::render`): the lake's totals (`GET /metrics`), or a line for each table (`per_table`: `GET /metrics/tables`).
pub fn metric_lines(tables: &Tables, per_table: bool) -> [Vec<(String, f64)>; 5] {
    const LINES: [(usize, &str, fn(&Brief) -> u64); 6] =
        [(0, "where=\"inline\"", |b| b.inline), (0, "where=\"sealed\"", |b| b.sealed), (1, "", |b| b.rows), (2, "", |b| b.bytes), (3, "", |b| b.entry), (4, "", |b| b.deleted)];
    let labels = |table: Option<&str>, more: &str| {
        let all: Vec<String> = table.map(|t| format!("table=\"{}\"", crate::metrics::label(t))).into_iter().chain((!more.is_empty()).then(|| more.to_string())).collect();
        if all.is_empty() { String::new() } else { format!("{{{}}}", all.join(",")) }
    };
    let mut samples: [Vec<(String, f64)>; 5] = Default::default();
    match per_table {
        true => tables.iter().for_each(|(t, b)| LINES.iter().for_each(|(i, more, get)| samples[*i].push((labels(Some(t.as_str()), more), get(b) as f64)))),
        false => LINES.iter().for_each(|(i, more, get)| samples[*i].push((labels(None, more), tables.values().map(get).sum::<u64>() as f64))),
    }
    samples
}

/// How often a leader's rounds read every table again (`refresh`, `outside::publish_named`): between sweeps they read only
/// the tables committed since their last round, so a table a round missed waits at most this. Every commit names its
/// tables to them (`Catalog::written`), and a gap or a new snapshot reads every table at once: the sweep is only the net
/// under that. Once a minute it read 1,700 entries a second on an idle leader of 100,000 tables.
pub const SWEEP: std::time::Duration = std::time::Duration::from_secs(600);

/// A sweep reads this many tables' entries at a time.
const SWEEP_PAGE: usize = 1000;

/// The tables a node knows, each by its `Brief` (`App::tables`): what a leader's tiering rounds look at, and what
/// `/metrics` adds up on every node.
pub type Tables = BTreeMap<String, Brief>;

/// Brings `tables` up to date for a round or a scrape: every table's entry at the first and once a `SWEEP` (a page at a
/// time, so no lock is held across it), and otherwise only the entries of the tables committed since the last
/// (`Catalog::written`: on a follower, those it was streamed). Its reads follow what changed, not how many tables the
/// lake holds (the write-set rule: designs/redesign/redesign.md §4). A table committed while it reads is in the next
/// set. One at a time: a leader's round and a scrape share the map.
pub async fn refresh(lake: &Lake, tables: &tokio::sync::Mutex<Tables>) -> Result<()> {
    let mut t = tables.lock().await;
    let read = async {
        match lake.cat.written("tier", SWEEP) {
            Some(names) => {
                for name in names {
                    match lake.cat.meta(&table_key(&name)).await? {
                        Some(m) => t.insert(name, Brief::of(&m)),
                        None => t.remove(&name), // (dropped, or renamed away)
                    };
                }
            }
            None => {
                let (mut of, mut from) = (Tables::new(), "t/".to_string());
                loop {
                    let (page, _) = lake.cat.scan_page(&from, "t0", SWEEP_PAGE, |_| true).await?;
                    for (key, raw) in &page {
                        let meta: std::sync::Arc<TableMeta> = lake.cat.parsed(key, raw)?;
                        of.insert(key[2..].to_string(), Brief::of(&meta));
                    }
                    match page.last() {
                        Some((key, _)) if page.len() == SWEEP_PAGE => from = format!("{key}\0"),
                        _ => break,
                    }
                }
                *t = of;
            }
        }
        anyhow::Ok(())
    };
    let read = read.await;
    if read.is_err() {
        lake.cat.missed("tier"); // (the next round reads every table)
    }
    read
}

/// Retention: drop log segments that every table and every streaming task has consumed, and
/// files replaced by compaction, once older than `grace_ms` (readers holding an older snapshot
/// may still use them). Catalog first, then the objects: a crash leaves only unreferenced objects (but an own table's folder,
/// at its drop's expiry: objects first, while its entry still keeps the folder, `expire_with`).
/// Over every table's entry: `expire_with` over a round's briefs reads only those with garbage due.
#[cfg(test)]
pub async fn expire(lake: &Lake, grace_ms: u64) -> Result<()> {
    expire_with(lake, grace_ms, &briefs(lake).await?, None).await
}

/// Every table's brief, from every table's entry read at once (a round's are `refresh`'s, a page at a time).
#[cfg(test)]
async fn briefs(lake: &Lake) -> Result<Tables> {
    Ok(TABLES.all(&lake.cat).await?.into_iter().map(|(name, m)| (name, Brief::of(&m))).collect())
}

/// `expire`, over the tables as a round knows them (`tier::refresh`): their marks hold the log, and of their entries it
/// reads those with replaced files past the grace, the staged ones, and the ones sharing a folder when some table has
/// garbage due. Every table's entry only when a kept drop expired (the folders still in use). A round's reads and
/// writes follow what is due, not the number of tables (step 5, piece 10f), and of the log what its last pass didn't read.
/// (Boxed where it is made: one copy of its body and its drop glue in the program, not one in each codegen unit that awaits it, step 16.)
pub fn expire_with<'a>(lake: &'a Lake, grace_ms: u64, briefs: &'a Tables, pass: Option<&'a mut LogPass>) -> futures::future::BoxFuture<'a, Result<()>> {
    Box::pin(expire_with_body(lake, grace_ms, briefs, pass))
}

/// `expire_with`'s body, as its box polls it.
async fn expire_with_body(lake: &Lake, grace_ms: u64, briefs: &Tables, pass: Option<&mut LogPass>) -> Result<()> {
    let cutoff = crate::log::now_ms().saturating_sub(grace_ms);
    // (a staged table or view a node left: let go, and not read below. Its name says it is one: `sys::staged_any`)
    let mut staged = vec![];
    for name in briefs.keys().filter(|n| crate::sys::staged_any(n)) {
        if let Some(m) = lake.cat.get::<TableMeta>(&table_key(name)).await? {
            staged.push((table_key(name), m));
        }
    }
    let was: Vec<String> = staged.iter().map(|(k, _)| k[2..].to_string()).collect();
    crate::replace::drop_stale_staged(lake, &mut staged).await?;
    let let_gone: std::collections::HashSet<&str> = was.iter().map(String::as_str).filter(|n| !staged.iter().any(|(k, _)| &k[2..] == *n)).collect();
    let tables: Vec<(&str, &Brief)> = briefs.iter().map(|(n, b)| (n.as_str(), b)).filter(|(n, _)| !let_gone.contains(n)).collect();
    // The log's floor is the least mark of the tables with rows still to tier. A table with none holds nothing back, and
    // its mark stays where it is: moving every such table's mark to the log's end wrote every table's entry after any
    // write to one (100,000 entries a round at 100,000 tables: step 5, piece 10f). Its readers find no rows of it in the
    // segments after its mark (`query::tail_segments` skips them), and the ones below the floor go.
    // (the log as far as the round's last pass read it: `LogPass`. None: from the least mark)
    let hwm = lake.visible();
    let mut fresh = LogPass::default();
    let pass = pass.unwrap_or(&mut fresh);
    let pending = pass.waiting(lake, briefs, hwm).await?;
    let mut held = tables.iter().filter(|(n, _)| pending.contains_key(*n)).map(|(_, b)| b.tiered).min().unwrap_or(hwm);
    let mut unknown = BTreeMap::new();
    for name in pending.keys().filter(|n| !briefs.contains_key(n.as_str())) {
        if let Some(m) = lake.cat.get::<TableMeta>(&table_key(name)).await? {
            held = held.min(m.tiered); // (a table the briefs don't know yet, made since they were read: it holds its rows too)
            unknown.insert(name.clone(), m.tiered);
        }
    }
    pass.hold(unknown);
    // (and below it, what a reader of the log still reads: a task, a view run again, a consumer group: `pins::floor`)
    let floor = crate::pins::floor(lake, held).await?;
    // Only segments that were ALREADY below the floor `grace_ms` ago: a query that read a table's
    // metadata just before it was tiered may still be reading them.
    let rounds = lake.state::<Rounds>()?;
    let floor = {
        let mut floors = rounds.floors.lock().unwrap();
        floors.push_back((crate::log::now_ms(), floor));
        while floors.len() > 1 && floors[1].0 <= cutoff {
            floors.pop_front();
        }
        if floors[0].0 <= cutoff { floors[0].1 } else { 0 }
    };
    // (`--changelog-secs`: the log is also a change feed, kept that long for `/watch?after=` replays.)
    let changelog = crate::env::secs("PONDRA_CHANGELOG_SECS").as_millis() as u64;
    let log_cutoff = cutoff.min(crate::log::now_ms().saturating_sub(changelog));
    let (segs, kept): (Vec<(String, std::sync::Arc<Segment>)>, Vec<(String, std::sync::Arc<Segment>)>) = lake.cat.segments(&seg_key(1), &seg_key(floor + 1)).await?
        .into_iter().partition(|(_, s)| s.ts_ms < log_cutoff);
    // A replaced file stays while a segment kept from before its replacement may name it: a file
    // commit's files are read from them by the log's readers (a task behind, `/watch?after=`).
    let next = match kept.first() {
        Some((_, s)) => Some(s.ts_ms),
        None => match lake.cat.scan_page(&seg_key(floor + 1), "s0", 1, |_| true).await?.0.first() { // (the first above it: one record)
            Some((_, raw)) => Some(serde_json::from_slice::<Segment>(raw)?.ts_ms),
            None => None,
        },
    };
    // Files live when a reader started stay while it reads (`pins`: a branch made, ADR-047).
    crate::pins::lapse(lake).await?; // (readers that stopped saying so, a pin on lease not renewed: before the files they kept are counted)
    let pins = crate::pins::held(lake).await?;
    let files_cutoff = next.map_or(cutoff, |ts| cutoff.min(ts)).min(pins.map_or(u64::MAX, |p| p.0));
    let mut dead: Vec<String> = segs.iter().filter(|(_, s)| !s.path.is_empty()).map(|(_, s)| s.path.clone()).collect();
    let mut deletes: Vec<String> = segs.iter().map(|(k, _)| k.clone()).collect();
    deletes.extend(segs.iter().filter(|(_, s)| s.path.is_empty()).map(|(k, _)| data_key(k[2..].parse().unwrap_or(0))));
    // Dropped tables kept past their time (ADR-043) go: their files are then orphans, swept a day on. An own table's folder goes whole first (below, I9e).
    #[derive(serde::Deserialize)]
    struct Kept { at_ms: u64, keep_ms: u64, meta: TableMeta, #[serde(default)] given: bool, #[serde(default)] purge: bool }
    let now = crate::log::now_ms();
    // (one dropped since a reader started stays: a branch may read its files)
    let dropped = lake.cat.scan::<Kept>("dt/", "dt0").await?;
    let expired = |d: &Kept| now >= d.at_ms + d.keep_ms && pins.is_none_or(|p| d.at_ms < p.0);
    deletes.extend(dropped.iter().filter(|(_, d)| expired(d)).map(|(k, _)| k.clone()));
    deletes.extend(dropped.iter().filter(|(_, d)| expired(d)).flat_map(|(_, d)| crate::rules::whole::tables_of(&d.meta.expect))); // (its whole-table rules' totals)
    deletes.extend(crate::undrop::expired(lake, now).await?); // (dropped definitions: no files, so no branch holds them)
    // The loads of a folder let go (copy.rs) with its last table: one no live table or kept drop uses. (Every table's
    // entry, for the folders in use: only when a kept drop expired.)
    let folder = |k: &str, m: &TableMeta| m.folder.clone().unwrap_or_else(|| k[3..].rsplit_once('/').map_or(k[3..].to_string(), |(n, _)| n.to_string()));
    // (a registered table's folder its DROP without PURGE hands back, `rf/` (`RELEASED`), written with this round's commit)
    let mut handed: BTreeMap<String, Vec<u8>> = BTreeMap::new();
    if dropped.iter().any(|(_, d)| expired(d)) {
        let live = TABLES.all(&lake.cat).await?;
        let mut used: std::collections::HashSet<String> = live.iter().filter(|(n, _)| !let_gone.contains(n.as_str())).map(|(n, m)| m.folder(n).to_string()).chain(dropped.iter().filter(|(_, d)| !expired(d)).map(|(k, d)| folder(k, &d.meta))).collect();
        // (I9e) An own table's folder (`TableMeta::kept_by`) holds files only its format's metadata names, which no sweep can
        // tell in use: it goes whole here, before this round's commit deletes the entry, which until then keeps the folder from
        // a new table (`ddl::free_folder`). UNDROP no longer takes a drop past its time (`ddl::undrop`). A folder that fails to go
        // keeps its entry, and is tried again next round.
        // (a drop that stays keeps its entry to a later round; its whole-table rules' totals, `rules::whole::tables_of`, still go with
        // this round's deletes, which is harmless: no UNDROP takes a drop past its time)
        let mut stays: Vec<String> = vec![];
        // (`used` names live tables' own folders and kept drops': a clone reading the folder doesn't keep it from going back, which keeps
        // its files, and a register is refused while the clone lists it (`Use::Shares`). No plain table takes a registered one's folder
        // in its place: CREATE OR REPLACE refuses a table another format keeps (`replace::replaceable`).)
        let mut at_released: Option<bool> = None; // (asked once a round)
        for (k, d) in dropped.iter().filter(|(_, d)| expired(d) && d.meta.registered && !d.purge) {
            let f = folder(k, &d.meta);
            if !used.contains(&f) {
                // (12-15 audit L10: while a node of a release before RELEASED runs, which would sweep a handed-back folder as gone, or
                // that can't be told yet, the drop and its folder stay to a later round; the round's other expiry goes on)
                let at = match at_released {
                    Some(at) => at,
                    None => *at_released.insert(matches!(crate::format::reached(lake, crate::format::RELEASED).await, Ok(true))),
                };
                let name = crate::ddl::aside_name(k).unwrap_or_default().to_string();
                if !at {
                    // (said each round it waits, so a drop that doesn't expire says why: 12-15 L3)
                    eprintln!("expiry: {name}'s drop keeps its folder data/{f} until every node knows the lake's format {} (a node of a release before it runs, or the leader hasn't looked yet)", crate::format::RELEASED);
                    stays.push(k.clone());
                    used.insert(f.clone());
                    continue;
                }
                handed.insert(crate::ddl::released_key(&f), crate::store::json(&crate::ddl::Released { name, at_ms: now }));
            }
        }
        // (I12b: what a give-out kept aside is in its table's folder, its format's: once nothing uses the folder, it goes whole too)
        for (k, d) in dropped.iter().filter(|(_, d)| expired(d) && (d.meta.kept_by().is_some() || d.given) && !(d.meta.registered && !d.purge)) {
            let f = folder(k, &d.meta);
            if !used.contains(&f) && own_folder_gone(lake, &f, d.at_ms.saturating_add(d.keep_ms)).await.is_err() { // (R4: only what was there by the drop's end)
                stays.push(k.clone());
            }
        }
        deletes.retain(|k| !stays.contains(k));
        let mut let_go: Vec<String> = dropped.iter().filter(|(_, d)| expired(d)).map(|(k, d)| folder(k, &d.meta)).filter(|f| !used.contains(f)).collect();
        let_go.sort();
        let_go.dedup();
        deletes.extend(crate::copy::gone(lake, &let_go).await?);
    }
    // The tables with replaced files past the grace (their briefs say when the oldest was let go), read fresh.
    let mut due = vec![];
    for (name, _) in tables.iter().filter(|(_, b)| b.garbage.is_some_and(|ts| ts < files_cutoff)) {
        if let Some(m) = lake.cat.get::<TableMeta>(&table_key(name)).await? {
            due.push((table_key(name), m));
        }
    }
    // A folder a clone shares (ADR-043): files there go only by the orphan sweep, which counts
    // every table listing them, never as one table's garbage. (Read when some garbage is due.)
    // (a restored branch's bases' files too, which any table may list, `backup::BASES`: a clone names its source's folder only)
    let mut shared: std::collections::HashSet<String> = [format!("{}/", crate::backup::BASES)].into();
    if !due.is_empty() {
        for (name, _) in tables.iter().filter(|(_, b)| b.shares) {
            if let Some(m) = lake.cat.get::<TableMeta>(&table_key(name)).await? {
                shared.extend(m.shares.iter().map(|f| format!("data/{f}/")));
            }
        }
        for (_, d) in crate::ddl::dropped(lake).await? {
            shared.extend(d.meta.shares.iter().chain(d.deleted.iter().flat_map(|m| &m.shares)).map(|f| format!("data/{f}/")));
        }
    }
    let mut puts: Vec<(String, Vec<u8>)> = handed.into_iter().collect();
    for (key, mut meta) in due {
        let (old, keep): (Vec<_>, Vec<_>) = meta.garbage.drain(..).partition(|(_, ts)| *ts < files_cutoff);
        let (deletes, kept): (Vec<_>, Vec<_>) = meta.garbage_deletes.drain(..).partition(|(_, ts)| *ts < files_cutoff);
        if !old.is_empty() || !deletes.is_empty() {
            let named = if deletes.is_empty() { Default::default() } else { named_deletes(lake, &meta).await? };
            dead.extend(old.into_iter().chain(deletes).map(|(p, _)| p).filter(|p| !named.contains(p) && !shared.iter().any(|f| p.starts_with(f))));
            (meta.garbage, meta.garbage_deletes) = (keep, kept);
            let garbage: std::collections::HashSet<&String> = meta.garbage.iter().map(|(p, _)| p).collect();
            let lost = meta.replaced.iter().filter(|f| !garbage.contains(&f.path)).map(|f| f.gone).max().unwrap_or(0);
            meta.replaced.retain(|f| garbage.contains(&f.path));
            crate::stamps::told_from(&mut meta, lost); // (before the files go: no version told names one)
            puts.push((key, json(&meta)));
        }
    }
    if !puts.is_empty() || !deletes.is_empty() {
        if deletes.iter().all(|k| k.starts_with("s/") || k.starts_with("d/")) {
            puts.push((crate::store::QUIET.into(), json(&true))); // (marks moved, segments and garbage let go: no read sees it, so remembered answers stay)
        }
        lake.cat.commit(puts, &deletes).await?;
    }
    lake.cat.wait_durable(lake.cat.committed()).await; // (replicated acks: forget objects only once the bucket has)
    futures::stream::iter(dead).for_each_concurrent(16, |path| async move { lake.delete(&path).await }).await; // (one round trip each)
    collect_orphans(lake).await
}

/// Every object in an own table's folder (`data/{folder}/`, I9e: CREATE TABLE … USING iceberg): its data files, manifests,
/// manifest lists and metadata, which only its format's metadata names. Listed whole first, then deleted in batches
/// (`delete_stream`, as `ddl::delete_lake` deletes a lake) through the lake's own client: nothing outside the folder. Only
/// objects last written by `ends_ms` (the drop's end): a writer that lost the lake mid-round and still runs this can't delete
/// a later table's, which took the folder once the entry went (an object written within the bucket's clock skew of the end
/// stays, a leftover as a stray write's).
async fn own_folder_gone(lake: &Lake, folder: &str, ends_ms: u64) -> Result<()> {
    use futures::TryStreamExt;
    let at = object_store::path::Path::from(format!("data/{folder}"));
    let listed: Vec<object_store::path::Path> = lake.store.list(Some(&at))
        .try_filter(|o| std::future::ready(o.last_modified.timestamp_millis() <= ends_ms as i64))
        .map_ok(|o| o.location).try_collect().await?;
    lake.store.delete_stream(futures::stream::iter(listed.into_iter().map(Ok)).boxed()).try_collect::<Vec<_>>().await?;
    Ok(())
}

/// (I9g) The live own tables (CREATE TABLE … USING iceberg), with their folders, that `own_upkeeps` keeps up next: those the orphan
/// sweep's hourly turn found (`collect_orphans`, under the lake's lock, which their upkeep doesn't hold while it reads), never a dropped
/// table's (its folder goes whole when its drop expires, `expire_with`; a drop is kept for the table's retention, its snapshots' span).
pub(crate) fn queue_upkeeps(lake: &Lake, tables: Vec<(String, String)>) -> Result<()> {
    *lake.state::<Rounds>()?.upkeep.lock().unwrap() = tables;
    Ok(())
}

/// (I9g) The own tables the last hourly turn queued (`queue_upkeeps`), each kept up as of now (`own_upkeep`), from the compaction step
/// before it takes the lake's lock (`App::compact_step`), so their reads of lists and manifests stall no writer: each takes `lock` only
/// for its move. `grace_ms`: the lake's (`App::retain_ms`). One whose upkeep fails is named and counted (`background_failures_total`,
/// `job="tiering"`, as the round it runs in), and the others go on. Its folder's orphans once a day (`own_orphans`, I9g-2).
pub async fn own_upkeeps(lake: &Lake, lock: &crate::lake_lock::LakeLock, grace_ms: u64) {
    let Ok(rounds) = lake.state::<Rounds>() else { return };
    let tables = std::mem::take(&mut *rounds.upkeep.lock().unwrap());
    if tables.is_empty() {
        return;
    }
    let (now, held) = match crate::pins::held(lake).await {
        Ok(held) => (crate::log::now_ms(), held),
        Err(e) => {
            eprintln!("upkeep of own tables: {e:#}");
            lake.node.metrics.job_failed("tiering");
            return;
        }
    };
    const DAY: u64 = 24 * 3_600_000;
    for (name, folder) in tables {
        // (its folder's orphans once a day, as the sweep looks at each of its parts)
        let part = object_store::path::Path::from(format!("data/{folder}")).to_string();
        let last = rounds.swept.lock().unwrap().1.get(&part).copied().unwrap_or(0);
        let orphans = now.saturating_sub(last) >= DAY;
        match own_upkeep(lake, &name, now, grace_ms, held, orphans, lock).await {
            Ok(()) if orphans => {
                rounds.swept.lock().unwrap().1.insert(part, now);
            }
            Ok(()) => {}
            Err(e) => {
                eprintln!("upkeep of {name}: {e:#}");
                lake.node.metrics.job_failed("tiering");
            }
        }
    }
}

/// (I9g) An own table's upkeep as of `now`, as an INSERT into it is written: its format's work outside the lake's lock (`own_read`),
/// then its move under `lock` (`own_point`). A move another write beat (an INSERT landed while it read) is read and written again, three
/// times at most this turn, else the next hourly turn goes again; a file it wrote and didn't point at is left for the orphan pass.
/// `held`: `pins::held`'s. `orphans`: its format says too what its kept chain names, and its folder's orphans go (`own_orphans`, I9g-2).
pub(crate) async fn own_upkeep(lake: &Lake, name: &str, now: u64, grace_ms: u64, held: Option<(u64, u64)>, orphans: bool, lock: &crate::lake_lock::LakeLock) -> Result<()> {
    for _ in 0..3 {
        let Some((from, up)) = own_read(lake, name, now, grace_ms, held, orphans).await? else { return Ok(()) };
        if own_point(lake, lock, name, &from, &up).await? {
            if orphans {
                own_orphans(lake, name, up.to.as_deref().unwrap_or(&from), &up.named, held).await?; // (I9g-2: after its move, outside the lock)
            }
            return Ok(());
        }
    }
    Ok(()) // (beaten each time: the next hourly turn goes again)
}

/// (I9g) `own_upkeep`'s reads, outside the lake's lock: the pointer its entry has (`from`), and its format's upkeep there
/// (`TableFormat::upkeep`), which lets go of the snapshots no longer current by its retention's start (its `retention`, else
/// `ddl::KEEP_MS`, at least the lake's grace `grace_ms`) or by the oldest pinned moment (`held`) if that is earlier; and of its past
/// metadata current only before the grace. A pin older than the table holds none of it (its reader reads no table), so pins that
/// all are hold nothing (12-14 audit M1: a branch's or a backup's from before turned its expiry off); with one since too, of which
/// `held` gives no more than the span, it is held from its making. None: no such table, or one its format keeps none up of.
pub(crate) async fn own_read(lake: &Lake, name: &str, now: u64, grace_ms: u64, held: Option<(u64, u64)>, orphans: bool) -> Result<Option<(String, crate::table_formats::Upkept)>> {
    let Some(meta) = lake.cat.get::<TableMeta>(&table_key(name)).await? else { return Ok(None) };
    let Some(upkeep) = meta.kept_by().and_then(crate::table_formats::named).and_then(|f| f.upkeep) else { return Ok(None) };
    let Some(from) = meta.ext.as_ref().and_then(|s| s.urls.first()).cloned() else { return Ok(None) };
    let made = meta.made.map_or(0, |m| m.1);
    let pinned = match held {
        Some((oldest, _)) if oldest >= made => oldest,
        Some((_, newest)) if newest >= made => made,
        _ => u64::MAX,
    };
    let keep = crate::table_formats::Keep {
        snapshots_from: now.saturating_sub(keep_ms(&meta).max(grace_ms)).min(pinned),
        metadata_from: now.saturating_sub(grace_ms).min(pinned),
        named: orphans,
    };
    Ok(Some((from, upkeep(lake, name, &meta, keep).await?)))
}

/// (I9g) `own_upkeep`'s move, under the lake's `lock` (as `App::record_pointer`'s is, and its check: `write::record_pointer`): the entry
/// read again, and pointed at the file its format wrote (`Upkept::to`) only if it still points at `from` (false: another write moved
/// it, or the table went, meanwhile: read again). In the same commit, its past kept from its oldest snapshot kept (`past_from`:
/// `past::own_then` refuses a moment before it; its versions are snapshot ids, so only the time is read, the version is the log's end
/// now), and what only the snapshots let go named put in its garbage as of now: `expire_with` deletes them once the lake's grace has
/// passed and no statement that began before this still runs (`readings.rs`), as a Pondra table's replaced files. True: moved, or
/// nothing to move.
pub(crate) async fn own_point(lake: &Lake, lock: &crate::lake_lock::LakeLock, name: &str, from: &str, up: &crate::table_formats::Upkept) -> Result<bool> {
    let Some(to) = &up.to else { return Ok(true) };
    let key = table_key(name);
    let _guard = lock.lock().await;
    let Some(mut entry) = lake.cat.get::<TableMeta>(&key).await? else { return Ok(false) };
    match entry.ext.as_mut().and_then(|s| s.urls.first_mut()) {
        Some(at) if at.as_str() == from => *at = to.clone(),
        _ => return Ok(false),
    }
    crate::table_formats::own_folder(name, &entry, to)?; // (a metadata file in its folder, as every move is: `write::record_pointer`)
    if let Some(ms) = up.past_from_ms {
        let v = lake.visible();
        entry.past_from = Some(entry.past_from.map_or((v, ms), |(a, b)| (a.max(v), b.max(ms))));
    }
    let at = crate::log::now_ms();
    entry.garbage.extend(up.gone.iter().map(|p| (p.clone(), at)));
    lake.cat.commit(vec![(key, json(&entry))], &[]).await?;
    crate::table_formats::hint_own(lake, name);
    Ok(true)
}

/// No object written after this (ms, by the bucket's clock) is one a reader listed that nothing names now (`pins::Held`'s newest):
/// an hour past its listing, since it is taken a while after its pin (`branch::snapshot` waits a minute for one), and two clocks
/// are read, a leader's and the bucket's. 0: no reader reads what nothing names.
fn listed_until(held: Option<(u64, u64)>) -> i64 { held.filter(|p| p.1 > 0).map_or(0, |p| p.1.saturating_add(3_600_000) as i64) }

/// (I9g-2) The objects in an own table's folder (`data/{folder}`, a path segment: never a sibling's) that neither its kept chain names
/// (`named`, its format's upkeep's) nor its entry's garbage holds (let go of, deleted once past the grace: `own_point`), a day old by the
/// bucket's clock (as `collect_orphans` judges them: a bulk INSERT writes its files long before it commits them) and written after the
/// newest pinned moment (a reader may read one nothing names): what a lost race, a killed writer or an upkeep beaten to its move left
/// (I9d). Outside the lake's lock: a write landing meanwhile names only objects younger than that, or ones `named` has. A chain that
/// names nothing sweeps nothing, and neither does a registered table's folder (another engine's too), or an entry no longer at
/// `at`, the metadata its move left (the chain `named` is): a RENAME and an UNDROP under the name meanwhile would have it list
/// another table's folder (12-14 audit L4), and a write landing since leaves this folder to the next day's turn.
pub(crate) async fn own_orphans(lake: &Lake, name: &str, at: &str, named: &std::collections::HashSet<String>, held: Option<(u64, u64)>) -> Result<()> {
    use futures::TryStreamExt;
    use object_store::path::Path;
    const DAY: i64 = 24 * 3_600_000;
    let Some(entry) = lake.cat.get::<TableMeta>(&table_key(name)).await? else { return Ok(()) };
    if named.is_empty() || entry.ext.as_ref().and_then(|s| s.urls.first()).is_none_or(|u| u != at) {
        return Ok(());
    }
    if lake.cat.get::<crate::ddl::Released>(&crate::ddl::released_key(entry.folder(name))).await?.is_some() {
        return Ok(()); // (a folder handed back by a registered table's DROP: another engine's files, none of ours to sweep)
    }
    // (12-15 audit M5: a registered table's folder is another engine's too, which may still write there through its own catalog:
    // nothing our chain doesn't name is ours to take, so a leftover of ours stays)
    if entry.registered {
        return Ok(());
    }
    let bucket_now = lake.bucket_ms();
    let pinned = listed_until(held);
    // (as the store lists a path)
    let mut named: std::collections::HashSet<String> = named.iter().chain(entry.garbage.iter().map(|(p, _)| p)).map(|p| Path::from(p.as_str()).to_string()).collect();
    if let Some((hint, _)) = crate::table_formats::hint_of(&entry, name) {
        named.insert(Path::from(hint).to_string()); // (the hint readers of the folder read: `table_formats::hint_own`)
    }
    // (I12b) What the table had before ALTER TABLE … SET USING gave it to its format, kept aside while a moment before reads it (`ddl::give_out`,
    // `past::table`), and what those it took the place of had (`in_place_of`): named while kept, as the orphan sweep names a kept drop's
    // (`in_use`). Once one expires, what only it named goes here a day on.
    let mut aside = entry.in_place_of.clone();
    while let Some(key) = aside {
        let Some(d) = lake.cat.get::<crate::ddl::Dropped>(&key).await? else { break };
        let was = crate::ddl::aside_name(&key).unwrap_or(name).to_string();
        in_use(lake, &was, &d.meta, &mut |p: &str| _ = named.insert(Path::from(p).to_string())).await?;
        aside = d.meta.in_place_of.clone();
    }
    let folder = format!("data/{}", entry.folder(name));
    let objects: Vec<object_store::ObjectMeta> = lake.store.list(Some(&Path::from(folder))).try_collect().await?;
    for o in objects {
        let at = o.last_modified.timestamp_millis();
        if bucket_now - at > DAY && at > pinned && !named.contains(o.location.as_ref()) {
            let _ = object_store::ObjectStoreExt::delete(&lake.store, &o.location).await; // (by the listed path itself)
        }
    }
    Ok(())
}

/// The position-delete files the table's files name: a replaced file's stay while another names
/// them, and go with the last (the orphan sweep's).
async fn named_deletes(lake: &Lake, meta: &TableMeta) -> Result<std::collections::HashSet<String>> {
    let mut named: std::collections::HashSet<String> = meta.files.iter().flat_map(|f| f.delete_files().cloned()).collect();
    for m in crate::manifest::list(lake, meta).await? {
        named.extend(crate::manifest::files(lake, &m).await?.iter().flat_map(|f| f.delete_files().cloned()));
    }
    Ok(named)
}

/// (I12b) What entry `m` of table `name` has in use, each object handed to `add` (lake-relative): what an outside view of it keeps
/// (`outside::View::in_use`), its manifests and the files and delete files they name, its sealed list, its inline and history files with
/// theirs, its garbage. The orphan sweep's for every table and kept drop of a folder (`collect_orphans`), and an own table's for the entries
/// its give-out kept aside (`own_orphans`). False: an outside view's couldn't be read (the sweep keeps its derived objects then).
async fn in_use(lake: &Lake, name: &str, m: &TableMeta, add: &mut (dyn FnMut(&str) + Send)) -> Result<bool> {
    let named = |f: &DataFile| std::iter::once(f.path.clone()).chain(f.delete_files().cloned()).collect::<Vec<_>>();
    let mut read = true;
    for view in crate::outside::all() {
        match (view.in_use)(lake, name, m).await {
            Ok(objects) => objects.iter().for_each(|p| add(p.as_str())),
            Err(_) => read = false,
        }
    }
    for manifest in crate::manifest::list(lake, m).await? {
        crate::manifest::files(lake, &manifest).await?.iter().flat_map(named).for_each(|p| add(p.as_str()));
        add(manifest.path.as_str());
    }
    m.sealed.iter().for_each(|s| add(s.list.as_str()));
    m.files.iter().chain(&m.versions).flat_map(named).for_each(|p| add(p.as_str()));
    m.garbage.iter().chain(&m.garbage_deletes).for_each(|(p, _)| add(p.as_str()));
    Ok(read)
}

/// Delete objects that no catalog entry points to and that are a day old: segments a node wrote
/// whose commit never happened, Parquet files from crashed tiering or insert jobs. (A day, because
/// a huge bulk insert writes its files long before it commits them.) One part of the lake at a
/// time, never the whole bucket at once (C5): `log/`, each table's folder, and the folders of
/// tables gone, each looked at once a day at most, and in each hourly round only as many as a day
/// of rounds needs to cover them all. Hourly, first, it hands the live own tables to their upkeep, which runs outside the lake's lock (`queue_upkeeps`, I9g).
/// (Boxed where it is made: one copy of its body and its drop glue in the program, not one in each codegen unit that awaits it, step 16.)
fn collect_orphans<'a>(lake: &'a Lake) -> futures::future::BoxFuture<'a, Result<()>> {
    Box::pin(collect_orphans_body(lake))
}

/// `collect_orphans`'s body, as its box polls it.
async fn collect_orphans_body(lake: &Lake) -> Result<()> {
    use futures::TryStreamExt;
    const DAY: u64 = 24 * SWEEP_EVERY;
    let rounds = lake.state::<Rounds>()?;
    let now = crate::log::now_ms();
    let bucket_now = lake.bucket_ms(); // (objects' times are the bucket's: a machine whose clock is ahead must not judge them old)
    if now.saturating_sub(rounds.swept.lock().unwrap().0) < SWEEP_EVERY {
        return Ok(());
    }
    rounds.swept.lock().unwrap().0 = now;
    crate::pins::sweep(lake).await?; // (readers gone: the pins of branches deleted)
    // An object that was there when a reader started may be one of its files (a branch's, of a table dropped
    // since, purged): it stays while that reader reads (`pins`, ADR-047).
    let pinned = listed_until(crate::pins::held(lake).await?);
    use object_store::path::Path;
    // A joined page's staged files (`stage/<slug>/<job>/`, taken by their INSERT as it runs: `writer::insert_staged`) go a job
    // folder at a time, once its newest file is an hour old: a page that never sent its INSERT. Never a file at a time, so a long
    // staging loses no early file while its last ones are still coming (the INSERT also counts them: `insert_staged`).
    let mut jobs: std::collections::HashMap<String, (i64, Vec<Path>)> = Default::default();
    for o in lake.store.list(Some(&Path::from("stage"))).try_collect::<Vec<object_store::ObjectMeta>>().await? {
        let job = o.location.as_ref().rsplit_once('/').map_or("", |(dir, _)| dir).to_string();
        let (newest, files) = jobs.entry(job).or_default();
        *newest = (*newest).max(o.last_modified.timestamp_millis());
        files.push(o.location);
    }
    for f in jobs.into_values().filter(|(newest, _)| bucket_now - newest > SWEEP_EVERY as i64).flat_map(|(_, files)| files) {
        let _ = object_store::ObjectStoreExt::delete(&lake.store, &f).await;
    }
    let key = |raw: &str| Path::from(raw).to_string(); // (a path as the store lists it: a few characters escaped)
    let mut tables = TABLES.all(&lake.cat).await?;
    queue_upkeeps(lake, tables.iter().filter(|(_, m)| m.kept_by().is_some()).map(|(n, m)| (n.clone(), m.folder(n).to_string())).collect())?; // (I9g: the live own tables, before the dropped ones join `tables`: a dropped one's folder goes whole when its drop expires)
    for (n, d) in crate::ddl::dropped(lake).await? {
        tables.push((n.clone(), d.meta)); // (kept to be undropped: its files are in use)
        tables.extend(d.deleted.map(|m| (crate::sys::deleted(&n), m)));
    }
    // (a folder's files are listed by its table, a table kept under its old name's, and its clones)
    let mut folders: std::collections::HashMap<String, Vec<(&str, &TableMeta)>> = Default::default();
    for (n, m) in &tables {
        for f in std::iter::once(m.folder(n)).chain(m.shares.iter().map(String::as_str)) {
            folders.entry(key(&format!("data/{f}"))).or_default().push((n.as_str(), m));
        }
    }
    // (a folder a registered table's DROP handed back, `rf/`: another engine's files, used until a register takes it: neither gone nor ours)
    let released: std::collections::HashSet<String> = crate::ddl::RELEASED_FOLDERS.all(&lake.cat).await?
        .into_iter().map(|(part, _)| key(&format!("data/{}", crate::ddl::folder_unpart(&part)))).collect();
    let listed = lake.store.list_with_delimiter(Some(&Path::from("data"))).await?; // (one request a thousand folders)
    if listed.common_prefixes.iter().any(|p| p.as_ref() == crate::backup::BASES) {
        // (a lake restored from a branch's backup: its bases' files, any table's (12-22 hunt C3: they went as a gone table's))
        folders.insert(crate::backup::BASES.into(), tables.iter().filter(|(_, m)| m.kept_by().is_none()).map(|(n, m)| (n.as_str(), m)).collect());
    }
    let gone = listed.common_prefixes.iter().map(|p| p.to_string()).filter(|p| !folders.contains_key(p) && !released.contains(p));
    // (a folder of a table another format keeps is that format's: never swept, its objects listed by that format (I9))
    let ours = folders.iter().filter(|(p, all)| !all.iter().any(|(_, m)| m.kept_by().is_some()) && !released.contains(*p)).map(|(p, _)| p.clone());
    let parts: Vec<String> = std::iter::once("log".to_string()).chain(ours).chain(gone).collect();
    let due: Vec<String> = {
        let swept = &rounds.swept.lock().unwrap().1;
        let mut due: Vec<(u64, String)> = parts.iter().map(|p| (swept.get(p).copied().unwrap_or(0), p.clone())).filter(|(at, _)| now - at >= DAY).collect();
        due.sort();
        due.into_iter().take(parts.len().div_ceil(24).max(1)).map(|(_, p)| p).collect()
    };
    for part in due {
        // A Bloom filter of the paths in use there, sized for them (a few megabytes for a million files: ADR-013).
        // (an outside format's objects a table not published in it has in use, `outside::View::in_use`: Iceberg's that a
        // load of a table served from its record wrote, `d-…` under its metadata/; those of versions before the current one
        // go, as anything else not in use does; none while that fails)
        let mut derived_kept = false;
        let used = match (part.as_str(), folders.get(&part)) {
            ("log", _) => {
                let segments = lake.cat.segments("s/", "s0").await?;
                let mut used = Seen::of(segments.len());
                segments.iter().for_each(|(_, s)| used.add(&key(&s.path)));
                used
            }
            (_, Some(all)) => {
                let mut used = Seen::of(all.iter().map(|(_, m)| m.files.len() + m.versions.len() + m.garbage.len() + m.garbage_deletes.len() + m.sealed.as_ref().map_or(0, |s| s.files as usize) + 64).sum());
                for (name, m) in all {
                    if !in_use(lake, name, m, &mut |p: &str| used.add(&key(p))).await? {
                        derived_kept = true;
                    }
                }
                used
            }
            _ => Seen::of(0), // (a table gone: nothing there is in use)
        };
        let at = Path::parse(&part)?; // (as listed: already escaped)
        let objects: Vec<object_store::ObjectMeta> = lake.store.list(Some(&at)).try_collect().await?;
        for o in objects {
            let old = bucket_now - o.last_modified.timestamp_millis() > DAY as i64;
            let derived = o.location.as_ref().contains("/metadata/d-") && !derived_kept;
            // (a table gone has no published copy: one its drop was still deleting as its node stopped goes here, 12-22 hunt C8)
            let ours = derived || !folders.contains_key(&part) || !crate::store::published(o.location.as_ref());
            if old && o.last_modified.timestamp_millis() > pinned && !used.has(o.location.as_ref()) && ours {
                let _ = object_store::ObjectStoreExt::delete(&lake.store, &o.location).await; // (by the listed path itself)
            }
        }
        rounds.swept.lock().unwrap().1.insert(part, now);
    }
    Ok(())
}

/// A Bloom filter of paths in use: a path it doesn't have is certainly not in use; one it has may
/// or may not be, and simply survives to the next round (about one in a hundred does).
struct Seen(Vec<u64>);

impl Seen {
    /// Room for `n` paths at ten bits each.
    fn of(n: usize) -> Seen { Seen(vec![0; (n.max(4096) * 10 / 64).next_power_of_two()]) }

    fn bits(&self, path: &str) -> [usize; 7] {
        let h = std::hash::BuildHasher::hash_one(&std::hash::BuildHasherDefault::<std::collections::hash_map::DefaultHasher>::default(), path);
        let (a, b) = ((h >> 32) as usize, (h as u32 | 1) as usize); // (double hashing: b is odd, so it strides)
        std::array::from_fn(|i| (a.wrapping_add(i.wrapping_mul(b))) % (self.0.len() * 64))
    }

    fn add(&mut self, path: &str) {
        for bit in self.bits(path) {
            self.0[bit / 64] |= 1 << (bit % 64);
        }
    }

    fn has(&self, path: &str) -> bool { self.bits(path).into_iter().all(|bit| self.0[bit / 64] >> (bit % 64) & 1 == 1) }
}

use crate::answer::storable;

/// One Parquet file of these rows, which carries its columns' min and max: an append table's, and a keyed table's, whose
/// reads skip a file by them (`hot::HotFiles`, `scan::Files`).
pub async fn write_file(lake: &Lake, table: &str, batches: &[RecordBatch], keys: &[String]) -> Result<Option<DataFile>> {
    let Some(first) = batches.iter().find(|b| b.num_rows() > 0) else { return Ok(None) };
    let meta = lake.cat.get::<TableMeta>(&table_key(table)).await?;
    let hot = crate::hot::of(lake).keeping(lake, meta.as_ref().map_or(table, |m| m.folder(table)), &first.schema());
    let indexed = crate::index::built(lake, table).await?;
    let mut file = Encoding::new(meta.as_ref(), first, keys, hot, &indexed)?;
    let batches = batches.to_vec();
    let file = blocking(move || {
        batches.iter().try_for_each(|b| file.write(std::slice::from_ref(b), false))?;
        Ok(file)
    }).await?;
    Ok(Some(file.put(lake, table, meta.as_ref()).await?))
}

/// Run CPU work (encoding Parquet) on a blocking thread. A statement's partitions each write their
/// own files, and polled in one task they took turns on one core to encode them: a bulk INSERT used
/// 1.3 of 4 cores.
pub(crate) async fn blocking<T: Send + 'static>(work: impl FnOnce() -> Result<T> + Send + 'static) -> Result<T> { tokio::task::spawn_blocking(work).await? }

/// What a file of a stream's rows is cut at, encoded, besides its rows: two row groups, well past
/// the 64 MB `maintain` takes for a small file, so a bulk INSERT's files aren't merged again right
/// after it (a load of TPC-H's lineitem was written twice, and the next statement's commit waited
/// for the merge). The writer's count runs a little over what it writes: cut at 64 MB, files came
/// out at 63.8, and were merged.
pub(crate) const FILE_BYTES: usize = 128 << 20;

/// A streamed file's bytes go to its object as they are encoded from this much on (`Encoding::send`); a smaller file is
/// one put.
const SEND_FROM: usize = 16 << 20;

/// Rows of a stream's file of at least this many bytes (`Encoding::add`) are encoded beside helper threads, when the stream is
/// one of fewer streams than cores (`write_streams_as`).
const APART: usize = 1 << 20;

/// The bytes of rows a stream's file takes at a time once it has one, on its way to the file (`handful`): the batches of one
/// step are encoded apart, so they are this many at most.
const HANDFUL: usize = 4 << 20;

/// Whether rows of `size` bytes are encoded beside helper threads: only those of a stream written apart, and `APART` bytes or more.
fn wants_helpers(apart: bool, size: usize) -> bool { apart && size >= APART }

/// A Parquet file being written a batch at a time (`write` on a blocking thread), with what its
/// entry will say of it. It holds the file's encoded bytes, never its rows, and the hot columns the
/// table is held with (`hot`), which the cache holds once the file is put.
struct Encoding {
    w: Box<dyn crate::file_formats::TableWriter>,
    format: &'static dyn crate::file_formats::TableFileFormat, // what it is written in (a file's name ends in its ending)
    ids: datafusion::arrow::datatypes::SchemaRef,
    rows: usize,
    sys: bool,
    noted: Noted,
    sending: Option<crate::store::Sending>, // (a file past `SEND_FROM`: on its way as it is encoded, `send`)
    apart: bool, // (some of its rows were written beside helpers: so is its end)
}

/// What a file's rows show as they are written, a batch at a time: its columns' min and max, its sketches, and whether the
/// cache keeps its columns (`hot`).
struct Noted {
    seen: crate::manifest::Seen, // (its columns' min and max: an append table's files and a keyed table's both)
    sketches: Option<crate::sketch::Sketches>, // (an append table's: a keyed file's would count a key's old versions too)
    hot: Option<crate::hot::Keeping>,
}

impl Noted {
    fn add(&mut self, b: &RecordBatch) -> Result<()> {
        self.seen.add(b)?;
        if let Some(sketches) = &mut self.sketches {
            sketches.add(b);
        }
        if self.hot.as_mut().is_some_and(|hot| !hot.keep(b)) {
            self.hot = None; // (the file is read from Parquet, then loaded)
        }
        Ok(())
    }
}

impl Encoding {
    /// A file of rows like `first`'s (it isn't written yet), and what it keeps of them for the cache (`hot::Hot::keeping`).
    /// (`indexed`: what the table's indexes ask of its files, `index::built`, read as the file begins.)
    fn new(meta: Option<&TableMeta>, first: &RecordBatch, keys: &[String], hot: Option<crate::hot::Keeping>, indexed: &crate::file_formats::Indexed) -> Result<Self> {
        let ids = field_ids(meta, &storable(&first.slice(0, 0))?.schema());
        let seen = crate::manifest::Seen::new(first.schema());
        let sketches = meta.is_none_or(|m| m.key.is_empty()).then(|| crate::sketch::Sketches::new(&first.schema()));
        let schema = first.schema();
        let format = meta.map_or(Ok(crate::file_formats::default()), |m| crate::file_formats::table(&m.file_format))?;
        let sys = schema.index_of(crate::text::ROW_ID).is_ok();
        // (its rows' ids go by their places, which a format that can't give them has written: `stored`)
        let ids = match sys || format.numbers() {
            true => ids,
            false => {
                let place = crate::scan::field(crate::file_formats::PLACE, datafusion::arrow::datatypes::DataType::Int64);
                Arc::new(datafusion::arrow::datatypes::Schema::new_with_metadata(ids.fields().iter().cloned().chain([place]).collect::<Vec<_>>(), ids.metadata().clone()))
            }
        };
        Ok(Encoding { w: format.writer(ids.clone(), keys, indexed)?, format, ids, rows: 0, sys, noted: Noted { seen, sketches, hot }, sending: None, apart: false })
    }

    /// `rows` written in order, on the memory of the node's own work (`own_work`). With `apart` (fewer streams still run
    /// than there are cores) and `APART` bytes or more, their columns are encoded beside helper threads, where there are any.
    fn write(&mut self, rows: &[RecordBatch], apart: bool) -> Result<()> {
        let size: usize = rows.iter().map(crate::answer::size).sum();
        let apart = wants_helpers(apart, size);
        self.apart |= apart;
        crate::machine::own_work(self.bytes().max(size), || self.add(rows, size, apart))
    }

    fn add(&mut self, rows: &[RecordBatch], size: usize, apart: bool) -> Result<()> {
        match apart.then(|| crate::spawns::helpers(crate::env::cores() - 1)).filter(|h| h.count > 0) {
            Some(h) => {
                let mut at = self.rows;
                let stored = rows.iter().map(|b| {
                    at += b.num_rows();
                    stored(b, &self.ids, at - b.num_rows())
                }).collect::<Result<Vec<_>>>()?;
                let (noted, w) = (&mut self.noted, &mut self.w);
                // (one helper notes the rows, this thread and the others encode their columns: both are over before an error is returned)
                let (noting, written) = std::thread::scope(|s| {
                    let noting = s.spawn(move || crate::machine::own_work(size, || rows.iter().try_for_each(|b| noted.add(b))));
                    let written = w.write_apart(&stored, h.count); // (this thread and the helpers that don't note)
                    (noting.join().unwrap_or_else(|_| Err(anyhow::anyhow!("the thread that noted a file's rows panicked"))), written)
                });
                noting.and(written)?;
            }
            None => {
                let mut at = self.rows;
                for b in rows {
                    self.noted.add(b)?;
                    self.w.write(&stored(b, &self.ids, at)?)?;
                    at += b.num_rows();
                }
            }
        }
        self.rows += rows.iter().map(RecordBatch::num_rows).sum::<usize>();
        Ok(())
    }

    /// Its size so far, encoded.
    fn bytes(&self) -> usize { self.w.bytes() }

    /// What it has encoded so far sent to its object, once that is `SEND_FROM` (then each time it has more): a file of a
    /// stream (`write_stream`) is cut at `FILE_BYTES`, and held whole it was that much a stream, the row group being
    /// encoded besides, and its buffer's growing copies (a view's fill on four cores: 640 of its 890 MB at its peak).
    /// A smaller file is put whole when it ends (`put`), as before.
    async fn send(&mut self, lake: &Lake, table: &str, meta: Option<&TableMeta>) -> Result<()> {
        let bytes = self.w.written(if self.sending.is_some() { 1 } else { SEND_FROM });
        if bytes.is_empty() {
            return Ok(());
        }
        if self.sending.is_none() {
            self.sending = Some(lake.send(&self.path(table, meta)).await?);
        }
        self.sending.as_mut().expect("just made").write(bytes).await
    }

    /// A new object's name in the table's folder.
    fn path(&self, table: &str, meta: Option<&TableMeta>) -> String { format!("data/{}/{}.{}", meta.map_or(table, |m| m.folder(table)), uuid::Uuid::new_v4(), self.format.ending()) }

    /// The file's bytes, finished, and its entry but for where it goes: its ranges typed in a lake of format 8 (`typed`).
    fn finish(self, typed: bool) -> Result<(Vec<u8>, DataFile)> {
        let Encoding { mut w, rows, sys, noted, format, apart, .. } = self;
        let Noted { mut seen, sketches, .. } = noted;
        let done = crate::machine::own_work(w.bytes(), || {
            if apart {
                let h = crate::spawns::helpers(crate::env::cores() - 1);
                w.end_apart(1 + h.count)?;
            }
            w.finish()
        })?; // (its statistics: the file's min and max, as its format kept them, without a second pass)
        let ((stats, bounds), nulls, sketch) = (crate::bounds::kept(&seen.ranges(done.stats.as_ref()), typed), Some(seen.nulls()), sketches.map(|s| s.done()).unwrap_or_default());
        let (bytes, sizes, split_offsets) = (done.bytes.len() as u64, done.stats.sizes(), done.stats.split_offsets());
        let buf = done.bytes;
        Ok((buf, DataFile { rows: rows as u64, bytes, stats, bounds, sizes, nulls, sketch, sys, split_offsets, format: crate::file_formats::recorded(format), words: done.words, ..Default::default() }))
    }

    /// The file finished and put in the table's folder, and its hot columns held there (a table whose
    /// columns are in memory reads the new file from memory at once).
    async fn put(mut self, lake: &Lake, table: &str, meta: Option<&TableMeta>) -> Result<DataFile> {
        let hot = self.noted.hot.take();
        let typed = crate::format::typed(lake).await?;
        let sending = self.sending.take();
        let path = sending.as_ref().map_or_else(|| self.path(table, meta), |s| s.path().to_string());
        let (buf, file) = blocking(move || self.finish(typed)).await?;
        let bytes = match sending {
            Some(sending) => sending.finish(buf).await?, // (the whole object's size: `finish` counted the rest alone)
            None => {
                let bytes = buf.len() as u64;
                lake.put(&path, buf).await?;
                bytes
            }
        };
        maybe_crash("after_parquet_put", &lake.node);
        if let Some(hot) = hot {
            let (room, at) = (crate::hot::of(lake).room_for(lake), path.clone());
            blocking(move || Ok(hot.put(&at, room))).await?;
        }
        Ok(DataFile { path, bytes, ..file })
    }
}

/// `b` as its file holds it: its columns as stored, under `ids`, and its rows' places in the file from `at` on where `ids` has a column more
/// (`file_formats::PLACE`).
fn stored(b: &RecordBatch, ids: &datafusion::arrow::datatypes::SchemaRef, at: usize) -> Result<RecordBatch> {
    let b = storable(b)?;
    if ids.fields().len() == b.num_columns() {
        return Ok(b.with_schema(ids.clone())?);
    }
    let places = datafusion::arrow::array::Int64Array::from_iter_values(at as i64..(at + b.num_rows()) as i64);
    Ok(RecordBatch::try_new(ids.clone(), b.columns().iter().cloned().chain([Arc::new(places) as _]).collect())?)
}

/// The columns as Iceberg knows them (`iceberg.rs`), each with its field id: a column's place
/// among the stored ones (a renamed column keeps it), the rows' system columns 1,000,001 on.
/// Readers that match a file's columns to the table's by id (Polars' `scan_iceberg`) need them.
fn field_ids(meta: Option<&TableMeta>, schema: &datafusion::arrow::datatypes::SchemaRef) -> datafusion::arrow::datatypes::SchemaRef {
    use datafusion::arrow::datatypes::DataType;
    use datafusion::parquet::arrow::PARQUET_FIELD_ID_META_KEY as ID;
    // (a table's: its column list's ids; a table an INSERT makes: its columns will be these, in this order)
    let list = meta.map(|m| m.column_list());
    let made: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).filter(|c| !crate::text::NAMES.contains(&c.as_str())).collect();
    let id = |name: &str| {
        let own = match &list {
            Some(l) => l.of_stored(name).map(|c| c.id as usize),
            None => made.iter().position(|c| c == name).map(|i| i + 1),
        };
        own.or_else(|| crate::text::NAMES.iter().position(|c| *c == name).map(|i| 1_000_001 + i))
    };
    // A list's elements have an id too, `column::ELEMENTS` past the column's (`iceberg.rs`: `element-id`): a reader that
    // matches a file's fields by id alone (DuckDB's `iceberg_scan`) reads a list whose elements have none as NULLs.
    let columns = list.as_ref().map_or(made.len(), |l| l.all().len());
    // A struct's fields (a FILE's) have theirs, by their places: `column::field_id`.
    let element = |t: &DataType, column: usize| {
        let id = crate::column::ELEMENTS as usize + column;
        let with = |f: &FieldRef, id: usize| {
            let mut m = f.metadata().clone();
            m.insert(ID.to_string(), id.to_string());
            std::sync::Arc::new(f.as_ref().clone().with_metadata(m))
        };
        match t {
            DataType::List(f) => DataType::List(with(f, id)),
            DataType::LargeList(f) => DataType::LargeList(with(f, id)),
            DataType::FixedSizeList(f, n) => DataType::FixedSizeList(with(f, id), *n),
            t => match crate::column::struct_fields(t) {
                Some(fs) => DataType::Struct(fs.iter().enumerate().map(|(k, f)| with(f, crate::column::field_id(column as u32, k) as usize)).collect()),
                None => t.clone(),
            },
        }
    };
    let fields: Vec<_> = schema.fields().iter().map(|f| match id(f.name()) {
        Some(i) => {
            let mut m = f.metadata().clone();
            m.insert(ID.to_string(), i.to_string());
            let t = if i <= columns { element(f.data_type(), i) } else { f.data_type().clone() };
            std::sync::Arc::new(f.as_ref().clone().with_metadata(m).with_data_type(t))
        }
        None => f.clone(),
    }).collect();
    std::sync::Arc::new(datafusion::arrow::datatypes::Schema::new_with_metadata(fields, schema.metadata().clone()))
}

/// Stream a query result into Parquet files of up to `max_rows` or `FILE_BYTES` each (bulk INSERT …
/// SELECT, a merge), a batch at a time as the rows come. A partitioned table's rows are split a
/// million at a time instead (each part held whole until it is written), so each file holds one
/// partition's (invariant 26).
pub async fn write_stream(lake: &Lake, table: &str, stream: SendableRecordBatchStream, max_rows: usize, keys: &[String], partition: Option<&str>) -> Result<Vec<DataFile>> {
    let meta = lake.cat.get::<TableMeta>(&table_key(table)).await?;
    write_rows(lake, table, meta.as_ref(), stream, max_rows, keys, partition, &Default::default(), None).await
}

/// `write_stream` of a table as `meta` has it, ended as `write_until` is.
#[allow(clippy::too_many_arguments)]
async fn write_rows(
    lake: &Lake, table: &str, meta: Option<&TableMeta>, rows: SendableRecordBatchStream, max_rows: usize, keys: &[String], partition: Option<&str>,
    stop: &std::sync::atomic::AtomicBool, running: Option<&AtomicUsize>,
) -> Result<Vec<DataFile>> {
    match partition {
        Some(spec) => write_parts_of(lake, table, meta, rows, max_rows.min(1_000_000), keys, spec, stop).await,
        None => write_until(lake, table, meta, rows, (max_rows, FILE_BYTES), keys, stop, running).await,
    }
}

/// The rows as files, each cut at so many rows or encoded bytes (`cut`), ended (`Stopped`) at the next batch once `stop` is
/// set: with no put under way, so every file it put is in its `Putting` and goes with it (a put dropped half way may still
/// land: a store's blocking write runs to its end). `running`: the write's streams that aren't at their end yet, this one among
/// them. While they are fewer than the cores, a file's batches are asked for a handful at a time (`handful`) and encoded apart.
/// None: on one core, whatever else runs (a fold's or a merge's, beside the node's queries).
async fn write_until(
    lake: &Lake, table: &str, meta: Option<&TableMeta>, stream: BoxStream<'_, datafusion::error::Result<RecordBatch>>, cut: (usize, usize), keys: &[String],
    stop: &std::sync::atomic::AtomicBool, running: Option<&AtomicUsize>,
) -> Result<Vec<DataFile>> {
    let (files, mut open) = (Putting::new(lake), None::<Encoding>);
    let mut stream = stream.fuse();
    // (the rows of the file being encoded, the ones in hand included: a handful asks for no more than the file takes)
    let mut in_file = 0;
    let mut asked = false;
    // (the next batch is worked out while the last one is encoded: a stream of one partition, `range()` or a VALUES, ran its
    // query and its encoding one after the other on one core. The same batches go to the same files, in the same order.)
    let mut writing = None;
    // (what the indexes ask, read once a call, when a file is first begun: an index made while this runs may miss it, as
    // it may any file already written)
    let mut indexed = None;
    loop {
        let apart = running.is_some_and(|n| n.load(Relaxed) < crate::env::cores());
        let most = if apart && asked { HANDFUL } else { 0 };
        let left = if in_file >= cut.0 { cut.0 } else { cut.0 - in_file };
        asked = true;
        let (written, next): (Option<Encoding>, Result<Vec<RecordBatch>>) = match writing.take() {
            Some(write) => {
                let write = std::pin::pin!(write);
                let fetch = std::pin::pin!(handful(&mut stream, most, left, stop));
                match futures::future::select(write, fetch).await {
                    // (an encode that fails drops the stream at once)
                    futures::future::Either::Left((written, next)) => (Some(written?), next.await),
                    // (a stream that fails waits for the encode under way, so nothing of the statement runs on after it)
                    futures::future::Either::Right((next, write)) => (Some(write.await?), next),
                }
            }
            None => (None, handful(&mut stream, most, left, stop).await),
        };
        // (a stream that failed: the file the last batch went to is dropped, never put)
        let next = next?;
        if let Some(mut file) = written {
            file.send(lake, table, meta).await?;
            match file.rows >= cut.0 || file.bytes() >= cut.1 {
                true => {
                    files.add([file.put(lake, table, meta).await?]);
                    in_file = 0;
                }
                false => open = Some(file),
            }
        }
        if next.is_empty() {
            break;
        }
        if stop.load(std::sync::atomic::Ordering::Relaxed) {
            return Err(Stopped.into());
        }
        let mut file = match open.take() {
            Some(file) => file,
            None => {
                // (a file's hot columns are the table's held ones when it is opened)
                let hot = crate::hot::of(lake).keeping(lake, meta.map_or(table, |m| m.folder(table)), &next[0].schema());
                if indexed.is_none() {
                    indexed = Some(crate::index::built(lake, table).await?);
                }
                Encoding::new(meta, &next[0], keys, hot, indexed.as_ref().expect("read above"))?
            }
        };
        in_file += next.iter().map(RecordBatch::num_rows).sum::<usize>();
        writing = Some(blocking(move || file.write(&next, apart).map(|_| file)));
    }
    if let Some(file) = open {
        files.add([file.put(lake, table, meta).await?]);
    }
    Ok(files.kept())
}

/// The next rows of `stream`: batches until they hold `most` bytes or `left` rows, or it ends (none: it has). At least one batch, if there is one; empty batches are passed over.
async fn handful(stream: &mut Fuse<BoxStream<'_, datafusion::error::Result<RecordBatch>>>, most: usize, left: usize, stop: &std::sync::atomic::AtomicBool) -> Result<Vec<RecordBatch>> {
    let (mut rows, mut bytes, mut count) = (vec![], 0, 0);
    while let Some(b) = stream.next().await {
        let b = b?;
        if stop.load(std::sync::atomic::Ordering::Relaxed) {
            return Err(Stopped.into());
        }
        if b.num_rows() == 0 {
            continue;
        }
        bytes += crate::answer::size(&b);
        count += b.num_rows();
        rows.push(b);
        if bytes >= most || count >= left {
            break;
        }
    }
    Ok(rows)
}

/// Each of `streams` written as `write_stream` writes it, at once (a plan's partitions): the files of all of them, or of
/// none. A stream that fails stops the others at their next batch (`write_until`: none is dropped half way through a
/// put, whose object could land after its delete), and every file any of them put is deleted (`Putting`); its error is
/// the write's.
pub async fn write_streams(lake: &Lake, table: &str, streams: impl IntoIterator<Item = SendableRecordBatchStream>, max_rows: usize, keys: &[String], partition: Option<&str>) -> Result<Vec<DataFile>> {
    let meta = lake.cat.get::<TableMeta>(&table_key(table)).await?;
    write_streams_as(lake, table, meta.as_ref(), streams, max_rows, keys, partition).await
}

/// `write_streams` of a table as `meta` has it (a CREATE TABLE … AS's table, written with its files: `write::in_one_commit`),
/// or None: a table not made yet, whose folder is its name.
pub async fn write_streams_as(lake: &Lake, table: &str, meta: Option<&TableMeta>, streams: impl IntoIterator<Item = SendableRecordBatchStream>, max_rows: usize, keys: &[String], partition: Option<&str>) -> Result<Vec<DataFile>> {
    let (put, stop) = (Putting::new(lake), std::sync::atomic::AtomicBool::new(false));
    let (files, stop) = (&put, &stop);
    let mut streams: Vec<_> = streams.into_iter().collect();
    let running = &AtomicUsize::new(streams.len()); // (the streams not at their end yet)
    // (a partitioned table's are put in order part by part: `write_parts_of`)
    if let Some(meta) = meta.filter(|m| !m.cluster.is_empty() && partition.is_none()) {
        let (pool, writers) = (lake.session().runtime_env().memory_pool.clone(), streams.len());
        streams = streams.into_iter().map(|rows| in_runs(pool.clone(), writers, meta, rows)).collect();
    }
    let writes = streams.into_iter().map(move |rows| {
        async move {
            let wrote = write_rows(lake, table, meta, rows, max_rows, keys, partition, stop, Some(running)).await;
            running.fetch_sub(1, Relaxed);
            match wrote {
                Ok(wrote) => Ok(files.add(wrote)),
                Err(e) => {
                    stop.store(true, std::sync::atomic::Ordering::Relaxed);
                    Err(e)
                }
            }
        }
    });
    let ended = futures::future::join_all(writes).await;
    match ended.into_iter().filter_map(Result::err).min_by_key(|e| e.is::<Stopped>()) {
        Some(e) => Err(e), // (the one that failed, not the ones it stopped)
        None => Ok(put.kept()),
    }
}

/// The most bytes of rows a run holds (`in_runs`), and the least that a small share of the memory makes it.
const RUN: std::ops::RangeInclusive<usize> = 32 << 20..=512 << 20;

/// The rows a sorted run is handed on in: a file is cut between batches, so a run in one batch would be one file.
const SLICE: usize = 65_536;

/// `rows`, one of the `writers` streams of a bulk write into a table with cluster columns, in runs, each sorted as the table's files
/// are (`hilbert::Ordered`): as many rows as `pool` has room for, and the runs of all the streams a sixteenth of it (`RUN`). Never
/// refused for want of memory: a run ends there, and a filter on the column then skips less.
fn in_runs(pool: Arc<dyn MemoryPool>, writers: usize, meta: &TableMeta, rows: SendableRecordBatchStream) -> SendableRecordBatchStream {
    let schema = rows.schema();
    let limit = match pool.memory_limit() {
        MemoryLimit::Finite(most) => most,
        _ => usize::MAX,
    };
    let most = (limit / 16 / writers.max(1)).clamp(*RUN.start(), *RUN.end());
    let runs = Runs { rows: rows.fuse(), cluster: meta.cluster.clone(), key: meta.key.clone(), pool, most, half: limit / 2, next: None, run: None };
    Box::pin(RecordBatchStreamAdapter::new(schema, futures::stream::try_unfold(runs, next_piece)))
}

/// Where `in_runs` is: its input, the batch that didn't fit the run before, and the run being handed on.
struct Runs {
    rows: futures::stream::Fuse<SendableRecordBatchStream>,
    cluster: Vec<String>,
    key: Vec<String>,
    pool: Arc<dyn MemoryPool>,
    most: usize, // (a run's bytes)
    half: usize, // (of the pool: the rest is left to the query the rows come from)
    next: Option<RecordBatch>,
    run: Option<Run>,
}

/// A sorted run, how many of its rows are handed on, and the memory it holds.
struct Run {
    rows: Arc<crate::hilbert::Ordered>,
    done: usize,
    _held: MemoryReservation,
}

/// The next slice of a sorted run; once all of them are handed on, the next run is read and sorted first.
async fn next_piece(mut runs: Runs) -> datafusion::error::Result<Option<(RecordBatch, Runs)>> {
    let failed = |e: anyhow::Error| datafusion::error::DataFusionError::External(e.into());
    let run = match runs.run.take().filter(|run| run.done < run.rows.rows()) {
        Some(run) => run,
        // (the last run's memory is let go by here, before the next asks for its own)
        None => {
            let (rows, _held) = next_run(&mut runs).await?;
            if rows.is_empty() {
                return Ok(None);
            }
            let (cluster, key) = (runs.cluster.clone(), runs.key.clone());
            let rows = blocking(move || crate::hilbert::Ordered::of(rows, &cluster, &key)).await.map_err(failed)?;
            Run { rows: Arc::new(rows), done: 0, _held }
        }
    };
    let (rows, from) = (run.rows.clone(), run.done);
    let piece = blocking(move || rows.piece(from, SLICE)).await.map_err(failed)?;
    runs.run = Some(Run { done: from + piece.num_rows(), ..run });
    Ok(Some((piece, runs)))
}

/// The rows of the next run, and the memory held for them and for putting them in order (16 bytes a row: the column's values in one
/// piece, and the rows' places). At least one batch while any is left; after that, no more than leaves the query they come from half of the pool.
async fn next_run(runs: &mut Runs) -> datafusion::error::Result<(Vec<RecordBatch>, MemoryReservation)> {
    let held = MemoryConsumer::new("clusters").register(&runs.pool);
    let (mut run, mut bytes) = (vec![], 0);
    loop {
        let next = match runs.next.take() {
            Some(b) => Some(b),
            None => runs.rows.next().await.transpose()?,
        };
        let Some(b) = next else { break };
        if b.num_rows() == 0 {
            continue; // (a run of none would look like the end)
        }
        let more = crate::answer::size(&b) + 16 * b.num_rows();
        match run.is_empty() {
            true => held.grow(more),
            false if bytes + more > runs.most || runs.pool.reserved() + more > runs.half || held.try_grow(more).is_err() => {
                runs.next = Some(b); // (it starts the next one)
                break;
            }
            false => {}
        }
        bytes += more;
        run.push(b);
    }
    Ok((run, held))
}

/// A write of several streams that one of the others ended (`write_streams`).
#[derive(Debug)]
struct Stopped;

impl std::fmt::Display for Stopped {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str("stopped: another stream of the write failed") }
}

impl std::error::Error for Stopped {}

/// The files a write put so far, handed over when it ends well (`kept`). Dropped before that (a stream that failed, or a
/// partition of a fill whose other partition failed: `write_streams` drops the rest), they are deleted and their columns
/// let go of: no commit names them, and each retry of a large fill left a whole copy of it until the sweep a day later
/// (12-01 audit L17). A file still being sent goes with its own drop (`store::Sending` aborts its upload).
struct Putting<'a> {
    lake: &'a Lake,
    files: std::sync::Mutex<Vec<DataFile>>,
}

impl<'a> Putting<'a> {
    fn new(lake: &'a Lake) -> Self { Putting { lake, files: Default::default() } }

    fn add(&self, files: impl IntoIterator<Item = DataFile>) { self.files.lock().unwrap().extend(files) }

    fn kept(self) -> Vec<DataFile> { std::mem::take(&mut *self.files.lock().unwrap()) }
}

impl Drop for Putting<'_> {
    fn drop(&mut self) {
        let gone: Vec<(String, u64)> = std::mem::take(&mut *self.files.lock().unwrap()).into_iter().map(|f| (f.path, f.bytes)).collect();
        let_files_go(self.lake, gone);
    }
}

/// Lets go of files no commit names (a write that failed, a file a bulk write's check rewrote): the hot cache forgets them, and
/// the sweep deletes them later. `files`: each one's path and bytes.
pub(crate) fn let_files_go(lake: &Lake, files: Vec<(String, u64)>) {
    if files.is_empty() {
        return;
    }
    crate::hot::of(lake).forget(&files);
    lake.delete_later(files.into_iter().map(|(p, _)| p).collect());
}

/// `batches` with each column of a type whose storage isn't its text marked as that type (`column_types::parsing`), so
/// `partition::split` names a part by the value as the type shows it: an INET's address, never its 16 bytes. The files
/// keep no Arrow schema (`plain`), so they are written as before.
fn held(meta: Option<&TableMeta>, batches: Vec<RecordBatch>) -> Result<Vec<RecordBatch>> {
    let Some(meta) = meta else { return Ok(batches) };
    batches.into_iter().map(|b| {
        let schema = crate::column_types::parsing(b.schema(), |n| meta.held_of(n));
        Ok(if std::sync::Arc::ptr_eq(&schema, &b.schema()) { b } else { b.with_schema(schema)? })
    }).collect()
}

/// `write_stream` for a partitioned table: `chunk` rows at a time, split by partition value.
async fn write_parts_of(lake: &Lake, table: &str, meta: Option<&TableMeta>, mut stream: SendableRecordBatchStream, chunk: usize, keys: &[String], spec: &str, stop: &std::sync::atomic::AtomicBool) -> Result<Vec<DataFile>> {
    let (files, mut pending, mut n) = (Putting::new(lake), vec![], 0);
    loop {
        let batch = stream.next().await.transpose()?;
        if stop.load(std::sync::atomic::Ordering::Relaxed) {
            return Err(Stopped.into());
        }
        let end = batch.is_none();
        if let Some(b) = batch {
            n += b.num_rows();
            pending.push(b);
        }
        if n >= chunk || (end && n > 0) {
            for (part, batches) in crate::partition::split(spec, held(meta, std::mem::take(&mut pending))?)? {
                let batches = match meta {
                    Some(m) => in_order(m, batches).await?, // (each part's own: the parts are cut from rows in any order)
                    None => batches,
                };
                files.add(write_file(lake, table, &batches, keys).await?.map(|f| DataFile { part, ..f }));
            }
            n = 0;
        }
        if end {
            return Ok(files.kept());
        }
    }
}

#[cfg(test)]
mod tests {
    /// A round's files are one a node where each has enough, one for about four million rows, and never two small ones.
    #[test]
    fn a_long_log_is_folded_into_files_worth_keeping() {
        let mb = |n: u64| n << 20;
        assert_eq!([(300, 40, 1), (4_000_000, mb(150), 1), (5_900_000, mb(200), 1)].map(|(rows, bytes, nodes)| super::fold_files(rows, bytes, nodes)), [1, 1, 1]);
        assert_eq!([(8_000_000, mb(300), 1), (10_000_000, mb(400), 1), (16_000_000, mb(600), 1)].map(|(rows, bytes, nodes)| super::fold_files(rows, bytes, nodes)), [2, 3, 4]);
        assert_eq!([(300, 40, 3), (1_000_000, mb(12), 3), (4_000_000, mb(150), 3), (24_000_000, mb(900), 3)].map(|(rows, bytes, nodes)| super::fold_files(rows, bytes, nodes)), [1, 2, 3, 6]);
    }

    /// A purge a leader wrote by a clock ahead of its successor's isn't settled at once: `now - when` below zero is no age at all.
    #[test]
    fn a_purge_from_a_clock_ahead_of_this_leaders_is_new() {
        let (mut t, mut dead) = (super::TableMeta::default(), super::TableMeta::default());
        t.purges.extend([(5, 1_000), (9, 100_000)]);
        assert!(!super::settle(&mut t, &mut dead, 99_000, 50_000), "nothing of it is to go yet");
        assert_eq!(t.purges, [(5, 1_000), (9, 100_000)]);
        assert!(super::settle(&mut t, &mut dead, 150_000, 50_000), "50 s on, every reader has passed it");
        assert_eq!(t.purges, [(9, 100_000)]);
    }

    /// A history merge leaves out the versions whose next came before the past it keeps (`Kind::History`).
    #[test]
    fn a_history_merge_keeps_the_versions_still_in_the_past() {
        use datafusion::arrow::array::{Int64Array, TimestampMicrosecondArray};
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        let schema = std::sync::Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false), Field::new("_dead_at", crate::sys::time(), true)]));
        let at = TimestampMicrosecondArray::from(vec![1_000_000, 3_000_000, 2_000_000]).with_timezone("UTC");
        let b = RecordBatch::try_new(schema, vec![std::sync::Arc::new(Int64Array::from(vec![1, 2, 3])), std::sync::Arc::new(at)]).unwrap();
        let kept = super::kept_since(&[b], 2_000).unwrap();
        let ids: Vec<i64> = kept.iter().flat_map(|b| b.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values().to_vec()).collect();
        assert_eq!(ids, [2, 3], "gone at 1 s, before the past from 2 s on");
        assert!(super::kept_since(&[], 2_000).unwrap().is_empty());
    }

    /// What a history merge leaves out moves where the past is whole from (`left_before`): the newest `_dead_in` and
    /// `_dead_at` of the versions that left before the cut. A row written with no `_dead_in` counts as its file's `ord`.
    #[tokio::test]
    async fn a_history_merge_says_how_far_the_versions_it_leaves_out_reach() -> Result<()> {
        use datafusion::arrow::array::{new_null_array, ArrayRef, Int64Array, TimestampMicrosecondArray};
        let dir = std::env::temp_dir().join(format!("pondra-left-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        crate::write::create_table(&lake, "k", r#"{"columns": [["id", "Int64"]], "key": ["id"]}"#).await?;
        let meta = lake.cat.get::<TableMeta>(&table_key("k")).await?.unwrap();
        let schema = history_schema(&meta)?;
        let columns = schema.fields().iter().map(|f| match f.name().as_str() {
            "id" => std::sync::Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef,
            "_dead_at" => std::sync::Arc::new(TimestampMicrosecondArray::from(vec![1_000_000, 2_000_000, 3_000_000]).with_timezone("UTC")),
            "_dead_in" => std::sync::Arc::new(Int64Array::from(vec![Some(5), None, Some(9)])),
            _ => new_null_array(f.data_type(), 3),
        }).collect();
        let file = write_file(&lake, "k", &[RecordBatch::try_new(schema, columns)?], &[]).await?.unwrap();
        let file = [DataFile { ord: 7, until: 3_000, ..file }];
        assert_eq!(left_before(&lake, &meta, &file, 2_500).await?, (7, 2_000), "1 and 2 left before 2.5 s: in 5, and 2 in its file's 7");
        assert_eq!(left_before(&lake, &meta, &file, 1_500).await?, (5, 1_000));
        assert_eq!(left_before(&lake, &meta, &file, 500).await?, (0, 0), "none left before 0.5 s");
        lake.cat.close().await?;
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    /// A history file that leaves the past moves where the past is whole from only when the table keeps one: a table
    /// that keeps none (the setting off for a round, or its leader unable to tell its nodes' format yet) let versions go
    /// unkept, and set there, AT would be taken across them (12-01 audit H2).
    #[tokio::test]
    async fn a_history_file_let_go_moves_the_past_only_where_one_is_kept() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-gap-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        crate::write::create_table(&lake, "k", r#"{"columns": [["id", "Int64"]], "key": ["id"]}"#).await?;
        let mut meta = lake.cat.get::<TableMeta>(&table_key("k")).await?.unwrap();
        let old = || vec![DataFile { path: "data/k/_history/old.parquet".into(), ord: 7, until: 1_000, ..DataFile::default() }];
        let me = "127.0.0.1:1".to_string();
        (meta.past_from, meta.versions) = (None, old());
        tidy_history(&lake, "k", &mut meta, std::slice::from_ref(&me), &me).await?;
        assert_eq!((meta.past_from, meta.versions.len()), (None, 0), "the file goes, and a table keeping no past keeps none");
        (meta.past_from, meta.versions) = (Some((3, 500)), old());
        tidy_history(&lake, "k", &mut meta, std::slice::from_ref(&me), &me).await?;
        assert_eq!(meta.past_from, Some((7, 1_000)), "one keeping its past keeps it from where the file's versions left it");
        (meta.past_from, meta.versions) = (Some((3, 500)), old());
        let_go_history(&mut meta, crate::log::now_ms());
        assert_eq!(meta.past_from, Some((7, 1_000)), "and so when a fold lets the file go (`tier_table`)");
        // (and a keyed table with a ttl keeps none: AT refuses it, `past::readable`)
        meta.ttl = Some(("id".into(), 60));
        assert!(!keeps_past(&meta), "a ttl's table keeps no past");
        lake.cat.close().await?;
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    use super::*;
    use datafusion::arrow::array::{ArrayRef, BooleanArray, Date32Array, Decimal128Array, Float64Array, Int64Array, StringArray, TimestampMicrosecondArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
    use datafusion::parquet::file::reader::{FileReader, SerializedFileReader};
    use std::sync::Arc;

    /// A file's ranges and NULL columns, taken from its footer as it is written, are those worked out
    /// from its rows (as files were described before): over three row groups, with a NULL, a NaN and a
    /// string past 64 bytes (no range: Parquet cuts it, and `text` keeps none).
    #[test]
    fn ranges_from_the_footer_are_the_rows() {
        let utc: Arc<str> = "UTC".into();
        let schema = Arc::new(Schema::new(vec![
            Field::new("i", DataType::Int64, true),
            Field::new("s", DataType::Utf8, false),
            Field::new("long", DataType::Utf8, false),
            Field::new("f", DataType::Float64, false),
            Field::new("d", DataType::Date32, false),
            Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, Some(utc.clone())), false),
            Field::new("dec", DataType::Decimal128(10, 2), false),
            Field::new("b", DataType::Boolean, false),
        ]));
        let batch = |from: i64| {
            let n: Vec<i64> = (from..from + 300_000).collect();
            let last = from == 600_000;
            let columns: Vec<ArrayRef> = vec![
                Arc::new(Int64Array::from_iter(n.iter().map(|&v| (v != 5).then_some(v)))),
                Arc::new(StringArray::from_iter_values(n.iter().map(|v| format!("s{}", v % 977)))),
                Arc::new(StringArray::from_iter_values(n.iter().map(|&v| if last && v == from + 299_999 { "z".repeat(70) } else { format!("a{v}") }))),
                Arc::new(Float64Array::from_iter_values(n.iter().map(|&v| if last && v == from + 7 { f64::NAN } else { v as f64 * 0.5 }))),
                Arc::new(Date32Array::from_iter_values(n.iter().map(|&v| (v % 20_000) as i32))),
                Arc::new(TimestampMicrosecondArray::from_iter_values(n.iter().map(|&v| v * 1_000_000)).with_timezone(utc.clone())),
                Arc::new(Decimal128Array::from_iter_values(n.iter().map(|&v| v as i128 * 3 - 900_000)).with_precision_and_scale(10, 2).unwrap()),
                Arc::new(BooleanArray::from_iter(n.iter().map(|&v| Some(v % 2 == 0)))),
            ];
            RecordBatch::try_new(schema.clone(), columns).unwrap()
        };
        let batches: Vec<RecordBatch> = [0, 300_000, 600_000].into_iter().map(batch).collect();
        let mut file = Encoding::new(None, &batches[0], &["i".to_string()], None, &Default::default()).unwrap();
        batches.iter().try_for_each(|b| file.write(std::slice::from_ref(b), false)).unwrap();
        let typed = Encoding::new(None, &batches[0], &["i".to_string()], None, &Default::default()).unwrap();
        let (_, typed) = batches.iter().try_fold(typed, |mut t, b| t.write(std::slice::from_ref(b), false).map(|_| t)).and_then(|t| t.finish(true)).unwrap();
        let (buf, entry) = file.finish(false).unwrap();
        let groups = SerializedFileReader::new(bytes::Bytes::from(buf)).unwrap().metadata().num_row_groups();
        assert!(groups >= 3, "{groups} row groups");
        assert_eq!(entry.rows, 900_000);
        assert!(entry.bounds.is_empty() && typed.stats.is_empty(), "text below format 8, typed at it");
        for (i, f) in schema.fields().iter().enumerate() {
            let cols: Vec<ArrayRef> = batches.iter().map(|b| b.column(i).clone()).collect();
            let rows = crate::sketch::min_max(&cols).and_then(|(lo, hi)| Some((crate::manifest::text(&lo)?, crate::manifest::text(&hi)?)));
            assert_eq!(entry.stats.get(f.name()), rows.as_ref(), "{}", f.name());
            let parse = |s: &String| datafusion::common::ScalarValue::try_from_string(s.clone(), f.data_type()).unwrap();
            let want = rows.as_ref().map(|(lo, hi)| (parse(lo), parse(hi)));
            let got = crate::bounds::Ranged::range(&typed, f.name(), f.data_type());
            assert_eq!(format!("{got:?}"), format!("{want:?}"), "{}, typed", f.name()); // (as text: a NaN is not equal to itself)
        }
        assert!(!entry.stats.contains_key("long") && !typed.bounds.contains_key("long"));
        assert_eq!(entry.nulls, Some(vec!["i".to_string()]));
    }

    /// A keyed table's newest generations form a run of 5 on P1's sizes, and a small last generation doesn't block it; the
    /// floor joins small generations of any size, `generations_of` sums an `ord`'s files, and `run` falls back to the
    /// newest 8 when sizes are too uneven for a run.
    #[test]
    fn small_generations_form_a_run_under_the_floor_and_run_falls_back_to_eight() {
        let file = |ord: u64, rows: u64| DataFile { ord, rows, ..Default::default() };
        let gens = |rows: &[u64]| rows.iter().enumerate().map(|(i, r)| (i as u64 + 1, *r)).collect::<Vec<_>>();
        assert_eq!(natural(&gens(&[200_000, 12_900, 21_900, 21_300, 19_100, 4_400])), 5);
        assert_eq!(natural(&gens(&[200_000, 20_000, 20_000, 20_000, 20_000, 4_000])), 5);
        assert_eq!(natural(&gens(&[70_000, 20_000])), 1);
        assert_eq!(natural(&gens(&[50_000, 10_000])), 2);
        assert_eq!(natural(&gens(&[1_000_000, 100_000, 100_000])), 2);
        assert_eq!(natural(&[]), 0);
        assert_eq!(natural(&gens(&[5])), 1);
        assert_eq!(generations_of(&[file(3, 10), file(1, 5), file(3, 7), file(2, 1)]), vec![(1, 5), (2, 1), (3, 17)]);
        let ten: Vec<DataFile> = (1..=10u64).map(|ord| file(ord, 100_000 * 3u64.pow((10 - ord) as u32))).collect();
        assert_eq!(run(&ten).iter().map(|f| f.ord).collect::<Vec<_>>(), (3..=10).collect::<Vec<u64>>());
    }

    /// A keyed table whose files went unchanged for `QUIET_MS` merges its newest run of 2 small generations, and not before:
    /// a publishing table, one with no moments, one whose newest generations are a run of 1, and one whose run is past
    /// `ONE_CLASS` rows never count as quiet.
    #[test]
    fn a_quiet_keyed_table_merges_its_run_of_two_and_no_other() {
        let file = |ord: u64, rows: u64| DataFile { ord, rows, ..Default::default() };
        let table = |files: Vec<DataFile>, moments: Vec<(u64, u64)>| {
            let mut m = TableMeta::with_columns(vec![("id".into(), "Int64".into())]);
            (m.key, m.files, m.moments) = (vec!["id".into()], files, moments);
            m
        };
        let t = 1_000_000u64;
        let m = table(vec![file(1, 200_000), file(2, 10_000), file(3, 10_000), file(4, 10_000)], vec![(4, t)]);
        assert_eq!(quiet_from(&m), Some(t + QUIET_MS));
        assert!(!soon(&m, t + QUIET_MS - 1) && soon(&m, t + QUIET_MS));
        let mut publishing = m.clone();
        publishing.publish = vec!["delta".into()];
        assert!(quiet_from(&publishing).is_none() && !soon(&publishing, t + 10 * QUIET_MS), "a published table compacts at 8");
        let unstamped = table(m.files.clone(), vec![]);
        assert!(quiet_from(&unstamped).is_none() && !soon(&unstamped, t + 10 * QUIET_MS), "no moments, no quiet");
        let one = table(vec![file(1, 200_000), file(2, 10_000)], vec![(2, t)]);
        assert!(quiet_from(&one).is_none() && !soon(&one, t + 10 * QUIET_MS), "a run of 1 is not quiet");
        let big = table(vec![file(1, 1_000_000), file(2, 600_000)], vec![(2, t)]);
        assert!(quiet_from(&big).is_none() && !soon(&big, t + 10 * QUIET_MS), "a run of 2 past the floor (a nightly batch's) is not quiet");
        let small = table(vec![file(1, 200_000), file(2, 20_000), file(3, 20_000)], vec![(3, t)]);
        assert_eq!(quiet_from(&small), Some(t + QUIET_MS), "a run of 2 within the floor is");
    }

    /// One keyed table of 200,000 rows, a generation of 1,000 rows every `every` ms, and rounds every 1,000 ms for 10 windows
    /// of `QUIET_MS` from `t0`, each round merged as `merge` would: when `soon`, the newest `natural` generations into one.
    /// Returns the merges the 4 rule wouldn't have made (`natural` under 4 at that round), the rows they rewrote, the most
    /// any one of them rewrote, and every merge.
    fn trickle(every: u64) -> (usize, u64, u64, usize) {
        let t0 = 1_000_000u64;
        let mut m = TableMeta::with_columns(vec![("id".into(), "Int64".into())]);
        (m.key, m.files, m.moments) = (vec!["id".into()], vec![DataFile { ord: 1, rows: 200_000, ..Default::default() }], vec![(1, t0 - 10 * QUIET_MS)]);
        let (mut due, mut commit) = (t0 + every, 1u64);
        let (mut quiet, mut rewritten, mut largest, mut merges) = (0usize, 0u64, 0u64, 0usize);
        for now in (t0 + 1_000..=t0 + 10 * QUIET_MS).step_by(1_000) {
            if now >= due {
                due += every;
                commit += 1;
                let ord = m.files.iter().map(|f| f.ord).max().unwrap_or(0) + 1;
                m.files.push(DataFile { ord, rows: 1_000, ..Default::default() });
                m.moments.push((commit, now));
            }
            if soon(&m, now) {
                let gens = generations_of(&m.files);
                let n = natural(&gens);
                let from = gens[gens.len() - n].0;
                let (old, mut kept): (Vec<DataFile>, Vec<DataFile>) = m.files.iter().cloned().partition(|f| f.ord >= from);
                let rows: u64 = old.iter().map(|f| f.rows).sum();
                if n < 4 {
                    quiet += 1;
                    rewritten += rows;
                    largest = largest.max(rows);
                }
                merges += 1;
                kept.push(DataFile { ord: old.iter().map(|f| f.ord).max().unwrap_or(0), rows, ..Default::default() });
                m.files = kept;
                commit += 1;
                m.moments.push((commit, now));
            }
        }
        (quiet, rewritten, largest, merges)
    }

    /// A trickle writing every half window never goes quiet, so only the 4 rule merges it; one writing every two windows
    /// merges its run of 2 once per window at most, each merge rewriting under `ONE_CLASS` rows.
    #[test]
    fn a_trickle_merges_quietly_at_most_once_a_window() {
        let (quiet, rewritten, _, merges) = trickle(QUIET_MS / 2);
        assert_eq!(quiet, 0, "a generation every {} ms: {quiet} quiet merges rewriting {rewritten} rows, {merges} merges in all", QUIET_MS / 2);
        let (quiet, rewritten, largest, merges) = trickle(2 * QUIET_MS);
        assert!(quiet > 0, "a generation every {} ms: no quiet merge at all ({merges} merges)", 2 * QUIET_MS);
        assert!(quiet <= 10 + 1, "a generation every {} ms: {quiet} quiet merges in 10 windows, rewriting {rewritten} rows", 2 * QUIET_MS);
        assert!(largest < ONE_CLASS, "a generation every {} ms: a quiet merge rewrote {largest} rows, {quiet} of them, {rewritten} in all", 2 * QUIET_MS);
    }

    /// A round reads every table once, then only the ones committed since (`refresh`, `Catalog::written`): a table made,
    /// one changed and one dropped are what it learns, and one it wasn't told of keeps its old brief until a sweep. A
    /// round that failed part way reads every table next (`missed`), as one does once a sweep is due.
    /// `GET /metrics` says the lake's totals of its tables' files, rows and sizes, and `GET /metrics/tables` a line for
    /// each table, in the same names.
    #[test]
    fn the_tables_lines_are_the_lakes_totals_or_one_for_each_table() {
        let brief = |n: u64| Brief { inline: n, sealed: 10 * n, rows: 100 * n, bytes: 1000 * n, entry: 7 * n, deleted: 3 * n, ..Default::default() };
        let tables: Tables = [("a".to_string(), brief(1)), ("b.c".to_string(), brief(2))].into();
        let [files, rows, bytes, entry, deleted] = metric_lines(&tables, false);
        assert_eq!(files, [("{where=\"inline\"}".to_string(), 3.0), ("{where=\"sealed\"}".to_string(), 30.0)]);
        assert_eq!((rows, bytes, entry, deleted), (vec![(String::new(), 300.0)], vec![(String::new(), 3000.0)], vec![(String::new(), 21.0)], vec![(String::new(), 9.0)]));
        let [files, rows, ..] = metric_lines(&tables, true);
        let line = |l: &str, v: f64| (l.to_string(), v);
        assert_eq!(files, [line("{table=\"a\",where=\"inline\"}", 1.0), line("{table=\"a\",where=\"sealed\"}", 10.0),
            line("{table=\"b.c\",where=\"inline\"}", 2.0), line("{table=\"b.c\",where=\"sealed\"}", 20.0)]);
        assert_eq!(rows, [line("{table=\"a\"}", 100.0), line("{table=\"b.c\"}", 200.0)]);
        let [files, ..] = metric_lines(&Tables::new(), false);
        assert_eq!(files, [("{where=\"inline\"}".to_string(), 0.0), ("{where=\"sealed\"}".to_string(), 0.0)], "a lake with no tables: zeros");
        // (a name with a quote, a backslash or a line break is escaped, as the text format reads it: 11-08 audit L6)
        let odd: Tables = [("say \"hi\"\\\n".to_string(), brief(1))].into();
        let [_, rows, ..] = metric_lines(&odd, true);
        assert_eq!(rows, [line(r#"{table="say \"hi\"\\\n"}"#, 100.0)]);
    }

    #[tokio::test]
    async fn a_round_reads_only_the_tables_committed_since_the_last() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-rounds-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        for t in ["a", "b", "c"] {
            crate::write::create_table(&lake, t, r#"{"columns": [["x", "Int64"]]}"#).await?;
        }
        let tables = tokio::sync::Mutex::new(Tables::new());
        refresh(&lake, &tables).await?;
        assert_eq!(tables.lock().await.keys().cloned().collect::<Vec<_>>(), ["a", "b", "c"]);
        tables.lock().await.get_mut("a").unwrap().tiered = 999; // (a brief only a sweep corrects)
        let mut b = lake.cat.get::<TableMeta>(&table_key("b")).await?.unwrap();
        b.tiered = 7;
        lake.cat.commit(vec![(table_key("b"), json(&b))], &[table_key("c")]).await?;
        crate::write::create_table(&lake, "d", r#"{"columns": [["x", "Int64"]]}"#).await?;
        refresh(&lake, &tables).await?;
        let briefs = tables.lock().await.clone();
        assert_eq!(briefs.keys().cloned().collect::<Vec<_>>(), ["a", "b", "d"]);
        assert_eq!((briefs["a"].tiered, briefs["b"].tiered), (999, 7), "only the tables committed were read");
        lake.cat.missed("tier");
        refresh(&lake, &tables).await?;
        assert_ne!(tables.lock().await["a"].tiered, 999, "a round after a failed one reads every table");
        lake.cat.again("tier", ["a".to_string()]);
        assert_eq!(lake.cat.written("tier", SWEEP), Some(["a".to_string()].into()));
        assert_eq!(lake.cat.written("tier", std::time::Duration::ZERO), None, "a sweep is due");
        assert_eq!(lake.cat.written("other", SWEEP), None, "a round's first call reads every table");
        lake.cat.close().await?;
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    /// Retention follows the write set (step 5, piece 10f): among 300 tables, rows in the log for one hold the log's floor
    /// at that table's mark, and an idle table holds nothing and isn't written. Once the one is tiered, its segments go,
    /// though every other table's mark is still where it was.
    #[tokio::test]
    async fn retention_writes_none_of_the_idle_tables_and_they_hold_no_segment() -> Result<()> {
        use std::sync::atomic::Ordering::Relaxed;
        let dir = std::env::temp_dir().join(format!("pondra-idle-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        for i in 0..300 {
            crate::write::create_table(&lake, &format!("t{i}"), r#"{"columns": [["x", "Int64"]]}"#).await?;
        }
        let from = lake.visible();
        for n in from + 1..=from + 3 {
            // (three log segments, each a row of t0's: inline, its rows' bytes not needed here)
            let seg = Segment { parts: BTreeMap::from([("t0".to_string(), vec![(0, 0, 1)])]), ..Default::default() };
            lake.cat.commit(vec![(seg_key(n), json(&seg))], &[]).await?;
            lake.advance(n);
        }
        let mark = |t: &'static str| {
            let lake = &lake;
            async move { lake.cat.get::<TableMeta>(&table_key(t)).await.unwrap().unwrap().tiered }
        };
        let segments = || async { lake.cat.segments(&seg_key(from + 1), "s0").await.unwrap().len() };
        let writes = || lake.node.metrics.catalog_writes.load(Relaxed);
        let before = writes();
        expire(&lake, 0).await?;
        assert!(writes() - before < 50, "retention wrote {} records among 300 tables", writes() - before);
        assert_eq!((mark("t0").await, mark("t1").await, mark("t299").await), (from, from, from), "no mark moved");
        assert_eq!(segments().await, 3, "t0's rows hold its segments");
        // (t0 tiered: its files hold the log to the end)
        let mut t0 = lake.cat.get::<TableMeta>(&table_key("t0")).await?.unwrap();
        t0.tiered = from + 3;
        lake.cat.commit(vec![(table_key("t0"), json(&t0))], &[]).await?;
        assert!(waiting(&lake, from, None, |t| (t == "t0").then_some(from + 3)).await?.is_empty(), "t0's rows are below its mark");
        let before = writes();
        expire(&lake, 0).await?;
        expire(&lake, 0).await?; // (a floor counts once it has held for the grace: here none)
        assert!(writes() - before < 50, "retention wrote {} records among 300 tables", writes() - before);
        assert_eq!(segments().await, 0, "no table has rows waiting: every segment goes, the idle tables' old marks hold none");
        assert_eq!(mark("t1").await, from, "an idle table's mark stays");
        lake.cat.close().await?;
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    /// A round's retention over its briefs (`expire_with`) reads and writes what is due, not every table: among 1,000, a
    /// table with rows in the log costs it the log's segments, and one with replaced files past the grace its own entry.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn retention_over_the_rounds_briefs_reads_only_what_is_due() -> Result<()> {
        use std::sync::atomic::Ordering::Relaxed;
        let dir = std::env::temp_dir().join(format!("pondra-briefs-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        for i in 0..1000 {
            crate::write::create_table(&lake, &format!("t{i}"), r#"{"columns": [["x", "Int64"]]}"#).await?;
        }
        expire_with(&lake, 0, &briefs(&lake).await?, None).await?; // (the first round sweeps for orphans, an hour's: every table's entry)
        let from = lake.visible();
        // (written now: a replaced file stays while a segment kept from before it was let go may name it)
        let seg = Segment { parts: BTreeMap::from([("t0".to_string(), vec![(0, 0, 1)])]), ts_ms: crate::log::now_ms(), ..Default::default() };
        lake.cat.commit(vec![(seg_key(from + 1), json(&seg))], &[]).await?;
        lake.advance(from + 1);
        let mut t5 = lake.cat.get::<TableMeta>(&table_key("t5")).await?.unwrap();
        t5.garbage = vec![("data/t5/gone.parquet".into(), 1)]; // (let go long ago: past any grace)
        lake.cat.commit(vec![(table_key("t5"), json(&t5))], &[]).await?;
        let briefs = briefs(&lake).await?;
        let (reads, writes) = (|| lake.node.metrics.catalog_reads.load(Relaxed), || lake.node.metrics.catalog_writes.load(Relaxed));
        let (r, w) = (reads(), writes());
        expire_with(&lake, 0, &briefs, None).await?;
        let (r, w) = (reads() - r, writes() - w);
        assert!(r < 50 && w < 50, "retention read {r} and wrote {w} records among 1,000 tables");
        assert!(lake.cat.get::<TableMeta>(&table_key("t5")).await?.unwrap().garbage.is_empty(), "t5's replaced file went");
        assert_eq!(lake.cat.segments(&seg_key(from + 1), "s0").await?.len(), 1, "t0's rows hold their segment");
        lake.cat.close().await?;
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    /// A round's pass over the log (`LogPass::waiting`) reads what the last one didn't: idle tables' old marks cost no read
    /// of the segments kept since. A table new to the briefs, or whose mark went back (undropped), is read from its
    /// mark, and so is one the briefs don't know yet while it is held (`expire_with`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_rounds_pass_reads_the_log_from_where_the_last_left_off() -> Result<()> {
        use std::sync::atomic::Ordering::Relaxed;
        let dir = std::env::temp_dir().join(format!("pondra-seen-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let base = lake.visible();
        // (100 segments, a row of `a` and of `b` in each, and of `new` in the 20th, of `u` in the 30th)
        let mut puts = vec![];
        for i in 1..=100u64 {
            let mut parts = BTreeMap::from([("a".to_string(), vec![(0, 0, 1)]), ("b".to_string(), vec![(0, 0, 1)])]);
            match i {
                20 => _ = parts.insert("new".into(), vec![(0, 0, 1)]),
                30 => _ = parts.insert("u".into(), vec![(0, 0, 1)]),
                _ => {}
            }
            puts.push((seg_key(base + i), json(&Segment { parts, ts_ms: crate::log::now_ms(), ..Default::default() })));
        }
        lake.cat.commit(puts, &[]).await?;
        lake.advance(base + 100);
        let brief = |tiered| Brief { tiered, ..Default::default() };
        let reads = || lake.node.metrics.catalog_reads.load(Relaxed);
        let mut seen = LogPass::default();
        let pass = async |seen: &mut LogPass, briefs: &Tables, upto: u64| {
            let r = reads();
            let rows = seen.waiting(&lake, briefs, upto).await?;
            anyhow::Ok((rows, reads() - r))
        };
        // The first pass reads from the least mark: `a`'s rows wait, `b`'s are in its files.
        let mut briefs = Tables::from([("a".to_string(), brief(base)), ("b".to_string(), brief(base + 100))]);
        let (rows, read) = pass(&mut seen, &briefs, base + 100).await?;
        assert_eq!((rows.get("a"), rows.get("b")), (Some(&100), None));
        assert!(read >= 100, "the first pass read {read} records");
        // `a` tiered: read from its mark once more, then not at all.
        briefs.insert("a".into(), brief(base + 100));
        let (rows, read) = pass(&mut seen, &briefs, base + 100).await?;
        assert!(!rows.contains_key("a") && !rows.contains_key("b") && read < 5, "{rows:?}, {read} records read");
        let (rows, read) = pass(&mut seen, &briefs, base + 100).await?;
        assert!(!rows.contains_key("a") && read < 5, "an idle pass read {read} records");
        // A new segment: only it is read.
        let seg = Segment { parts: BTreeMap::from([("a".to_string(), vec![(0, 0, 1)])]), ts_ms: crate::log::now_ms(), ..Default::default() };
        lake.cat.commit(vec![(seg_key(base + 101), json(&seg))], &[]).await?;
        lake.advance(base + 101);
        let (rows, read) = pass(&mut seen, &briefs, base + 101).await?;
        assert_eq!((rows.get("a"), rows.get("b")), (Some(&1), None));
        assert!(read < 5, "a pass over one new segment read {read} records");
        // `b` undropped at an older mark, `new` made with one: each read from its own.
        briefs.insert("b".into(), brief(base + 40));
        briefs.insert("new".into(), brief(base + 10));
        let (rows, _) = pass(&mut seen, &briefs, base + 101).await?;
        assert_eq!((rows.get("a"), rows.get("b"), rows.get("new")), (Some(&1), Some(&60), Some(&1)));
        // All tiered: idle again. `u`, which the briefs don't know, held at its mark: read from there until they do.
        for t in ["a", "b", "new"] {
            briefs.insert(t.into(), brief(base + 101));
        }
        pass(&mut seen, &briefs, base + 101).await?;
        let (rows, read) = pass(&mut seen, &briefs, base + 101).await?;
        assert!(rows.is_empty() && read < 5, "{rows:?}, {read} records read");
        seen.hold(BTreeMap::from([("u".to_string(), base + 25)]));
        let (rows, _) = pass(&mut seen, &briefs, base + 101).await?;
        assert_eq!(rows.get("u"), Some(&1), "a held table is read from its mark");
        briefs.insert("u".into(), brief(base + 30));
        let (rows, _) = pass(&mut seen, &briefs, base + 101).await?;
        assert_eq!(rows.get("u"), None, "its rows are in its files");
        lake.cat.close().await?;
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    /// A table whose columns are in memory keeps each file it writes there, however big the batches its rows are cut from:
    /// a million rows in slices of 8,192, each of which holds the whole batch's buffers.
    #[tokio::test]
    async fn a_file_written_of_a_big_batchs_slices_is_in_memory_at_once() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let dir = std::env::temp_dir().join(format!("pondra-kept-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from_iter_values(0..1 << 20)) as ArrayRef])?;
        let slices: Vec<RecordBatch> = (0..batch.num_rows()).step_by(8192).map(|at| batch.slice(at, 8192)).collect();
        let hot = crate::hot::of(&lake);
        let cold = write_file(&lake, "t", &slices, &[]).await?.unwrap();
        assert!(!hot.has(&cold.path), "a table nobody read");
        hot.held(&cold.path, "id", vec![batch.column(0).clone()]);
        let next = write_file(&lake, "t", &slices, &[]).await?.unwrap();
        assert!(hot.has(&next.path));
        lake.cat.close().await?;
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    /// A streamed write's batches go to its files in order, each file put once it holds `max_rows`, while the next batch
    /// is worked out as one is encoded. A stream that fails is the write's error, once the encode under way is done: the
    /// file it was filling is never put, and those put before it, in no version, are deleted (`Putting`). Streams written
    /// together (`write_streams`) give the files of all of them, or leave none when one fails.
    #[tokio::test]
    async fn a_streamed_write_keeps_its_order_and_ends_at_a_failed_stream() -> Result<()> {
        use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = |k: i64| RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from_iter_values(k * 1000..k * 1000 + 1000)) as ArrayRef]).unwrap();
        let stream = |fail: bool| -> SendableRecordBatchStream {
            let mut items: Vec<datafusion::error::Result<RecordBatch>> = (0..10).map(|k| Ok(batch(k))).collect();
            if fail {
                items.push(Err(datafusion::error::DataFusionError::Execution("the query stopped".into())));
            }
            Box::pin(RecordBatchStreamAdapter::new(schema.clone(), futures::stream::iter(items)))
        };
        let dir = std::env::temp_dir().join(format!("pondra-streamed-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let files = write_stream(&lake, "t", stream(false), 2500, &[], None).await?;
        assert_eq!(files.iter().map(|f| f.rows).collect::<Vec<_>>(), [3000, 3000, 3000, 1000]);
        for (k, f) in files.iter().enumerate() {
            let (lo, hi) = (k as i64 * 3000, (k as i64 * 3000 + 2999).min(9999));
            assert_eq!(f.stats.get("id"), Some(&(lo.to_string(), hi.to_string())), "file {k}");
        }
        let parquet = |d: &std::path::Path| walk(d).into_iter().filter(|p| p.extension().is_some_and(|e| e == "parquet")).count();
        let before = parquet(&dir);
        assert_eq!(before, 4);
        let Err(err) = write_stream(&lake, "u", stream(true), 2500, &[], None).await else { panic!("the stream's error") };
        assert!(format!("{err:#}").contains("the query stopped"), "{err:#}");
        // (deleted by a task of their own: `Lake::delete_later`)
        let settled = |want: usize| {
            let dir = dir.clone();
            async move {
                for _ in 0..200 {
                    if parquet(&dir) == want {
                        return true;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
                false
            }
        };
        assert!(settled(before).await, "the files put before the error are deleted: {} files", parquet(&dir));
        let files = write_streams(&lake, "v", [stream(false), stream(false)], 2500, &[], None).await?;
        assert_eq!((files.len(), files.iter().map(|f| f.rows).sum::<u64>()), (8, 20_000), "two streams' files");
        let Err(_) = write_streams(&lake, "w", [stream(false), stream(true), stream(false)], 2500, &[], None).await else { panic!("a stream's error") };
        assert!(settled(before + 8).await, "a failed stream leaves none of the others' files either: {} files", parquet(&dir));
        lake.cat.close().await?;
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    /// A streamed file past `SEND_FROM` goes to its object in parts as it is encoded (`Encoding::send`, `store::Sending`):
    /// the object is the file whole, its entry's size its size, its rows all there; and an upload dropped before its end
    /// (its statement failed) leaves no object.
    #[tokio::test]
    async fn a_big_streamed_file_goes_out_in_parts_as_it_is_encoded() -> Result<()> {
        use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false), Field::new("body", DataType::Utf8, false)]));
        let mut x = 0x9E37_79B9_7F4A_7C15u64;
        let mut hex = move || {
            (0..6).map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                format!("{x:016x}")
            }).collect::<String>()
        };
        let batches: Vec<datafusion::error::Result<RecordBatch>> = (0..80i64)
            .map(|k| {
                let ids = Int64Array::from_iter_values(k * 10_000..(k + 1) * 10_000);
                let body = StringArray::from_iter_values((0..10_000).map(|_| hex()));
                Ok(RecordBatch::try_new(schema.clone(), vec![Arc::new(ids) as ArrayRef, Arc::new(body)]).unwrap())
            })
            .collect();
        let dir = std::env::temp_dir().join(format!("pondra-sent-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        // (keyed: row groups of 256k rows, ~13 MB each, so the file's bytes pass `SEND_FROM` long before its end)
        let stream = Box::pin(RecordBatchStreamAdapter::new(schema.clone(), futures::stream::iter(batches)));
        let files = write_stream(&lake, "t", stream, 4_000_000, &["id".to_string()], None).await?;
        let [file] = &files[..] else { panic!("one file, not {}", files.len()) };
        let on_disk = std::fs::read(dir.join(&file.path))?;
        assert!(file.bytes > SEND_FROM as u64 * 2, "{}", file.bytes);
        assert_eq!((on_disk.len() as u64, file.rows), (file.bytes, 800_000));
        let read = datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(on_disk))?.build()?;
        let (mut rows, mut sum) = (0, 0i64);
        for b in read {
            let b = b?;
            rows += b.num_rows();
            sum += b.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values().iter().sum::<i64>();
        }
        assert_eq!((rows, sum), (800_000, (0..800_000i64).sum()));
        let mut gone = lake.send("data/t/gone.parquet").await?;
        gone.write(vec![7; 20 << 20]).await?;
        drop(gone);
        // (its parts are taken away by a task of their own: waited for, up to a loaded runner's 10 s, not a fixed sleep)
        let ends = std::time::Instant::now() + std::time::Duration::from_secs(10);
        let left = loop {
            let left: Vec<_> = std::fs::read_dir(dir.join("data/t"))?.map(|e| e.map(|e| e.file_name())).collect::<std::io::Result<_>>()?;
            if left.len() == 1 || std::time::Instant::now() > ends {
                break left;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        };
        assert_eq!(left.len(), 1, "an upload dropped before its end leaves nothing, its parts neither: {left:?}");
        lake.cat.close().await?;
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    /// A table about to publish as Iceberg with a struct column (5-TY-c3e): a file whose struct's fields have no field ids,
    /// as Pondra wrote them before, is rewritten with them first (DuckDB's `iceberg_scan` read its fields as NULLs), its
    /// rows as they were; a file with them stays. Until that is done the table is `unchecked`, which Iceberg's publishing
    /// waits for (`outside::publish_named`).
    #[tokio::test]
    async fn a_structs_older_file_is_rewritten_with_its_fields_ids_before_it_publishes_as_iceberg() -> Result<()> {
        use datafusion::arrow::array::StructArray;
        use datafusion::arrow::datatypes::Fields;
        use datafusion::parquet::arrow::PARQUET_FIELD_ID_META_KEY as ID;
        let dir = std::env::temp_dir().join(format!("pondra-struct-ids-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        crate::write::create_table(&lake, "t", r#"{"columns": [["id", "Int64"], ["s", "Struct(\"a\": Int64, \"b\": Utf8)"]]}"#).await?;
        let pair = Fields::from(vec![Field::new("a", DataType::Int64, true), Field::new("b", DataType::Utf8, true)]);
        let rows = |ids: bool| {
            let id = |f: Field, i: &str| if ids { f.with_metadata([(ID.to_string(), i.to_string())].into()) } else { f };
            let schema = Arc::new(Schema::new(vec![id(Field::new("id", DataType::Int64, true), "1"), id(Field::new("s", DataType::Struct(pair.clone()), true), "2")]));
            let s = StructArray::try_new(pair.clone(), vec![Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef, Arc::new(StringArray::from(vec![Some("x"), None]))], None).unwrap();
            RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1, 2])), Arc::new(s)]).unwrap()
        };
        // (the older file: its columns' ids, none for the struct's fields)
        let mut w = ArrowWriter::try_new(Vec::new(), rows(true).schema(), None)?;
        w.write(&rows(true))?;
        let bytes = w.into_inner()?;
        let mut meta = lake.cat.get::<TableMeta>(&table_key("t")).await?.unwrap();
        let older = format!("data/{}/older.parquet", meta.folder("t"));
        lake.put(&older, bytes.clone()).await?;
        let stream = Box::pin(datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(rows(false).schema(), futures::stream::iter([Ok::<_, datafusion::error::DataFusionError>(rows(false))])));
        let newer = write_stream(&lake, "t", stream, 1000, &[], None).await?;
        meta.files = newer.clone();
        meta.files.push(DataFile { path: older.clone(), rows: 2, bytes: bytes.len() as u64, ..Default::default() });
        meta.publish = vec!["iceberg".into()];
        assert!(meta.struct_ids, "a table made now is checked already");
        meta.struct_ids = false; // (as a table made before 5-TY-c3e)
        lake.cat.commit(vec![(table_key("t"), json(&meta))], &[]).await?;
        assert!(unchecked(&meta) && Brief::of(&meta).untidy, "it waits for maintain");
        // (a round reads so many footers at most, and the next goes on from where it got to)
        let mut part = meta.clone();
        let (first, through) = without_struct_ids(&lake, "t", &mut part, 1).await?;
        part.struct_ids_after = through.clone();
        let (second, last) = without_struct_ids(&lake, "t", &mut part, 1).await?;
        assert!(through.is_some() && last.is_none());
        assert_eq!(first.into_iter().chain(second).collect::<Vec<_>>(), [older.clone()], "two rounds of one footer find the older file");
        let ctx = lake.session();
        assert!(!struct_ids(&lake, &ctx, meta.files[1].clone()).await? && struct_ids(&lake, &ctx, meta.files[0].clone()).await?);
        let other = DataFile { path: format!("data/{}/kept.lance", meta.folder("t")), rows: 2, bytes: 9, format: "lance".into(), ..Default::default() };
        assert!(!struct_ids(&lake, &ctx, other).await?, "a file in another format: rewritten in Parquet, its bytes unread");
        assert!(maintain(&lake, "t", &["me".to_string()], "me", false, None).await?);
        let after = lake.cat.get::<TableMeta>(&table_key("t")).await?.unwrap();
        assert!(after.struct_ids && after.struct_ids_after.is_none() && !unchecked(&after));
        assert!(after.files.iter().any(|f| f.path == newer[0].path) && !after.files.iter().any(|f| f.path == older), "the newer file stays, the older one is rewritten");
        assert_eq!(after.files.iter().map(|f| f.rows).sum::<u64>(), 4);
        for f in &after.files {
            assert!(struct_ids(&lake, &ctx, f.clone()).await?, "{}", f.path);
        }
        lake.cat.close().await?;
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    fn walk(d: &std::path::Path) -> Vec<std::path::PathBuf> {
        let mut out = vec![];
        for e in std::fs::read_dir(d).into_iter().flatten().flatten() {
            let p = e.path();
            if p.is_dir() { out.extend(walk(&p)) } else { out.push(p) }
        }
        out
    }

    /// A round's merges wait out the pacer's rest while the node's foreground runs (`pace`, R1), unless the table fell
    /// behind its writes: its small files past twice a merge's width are merged at once.
    #[tokio::test]
    async fn merges_wait_out_the_pacers_rest_unless_the_table_fell_behind() -> Result<()> {
        use datafusion::arrow::array::{ArrayRef, Int64Array};
        use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
        let dir = std::env::temp_dir().join(format!("pondra-paced-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        crate::write::create_table(&lake, "t", r#"{"columns": [["id", "Int64"]]}"#).await?;
        let rows = RecordBatch::try_from_iter(vec![("id", std::sync::Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef)])?;
        let add = |n: usize| {
            let (lake, rows) = (&lake, rows.clone());
            async move {
                let mut meta = lake.cat.get::<TableMeta>(&table_key("t")).await?.unwrap();
                for _ in 0..n {
                    let stream = Box::pin(RecordBatchStreamAdapter::new(rows.schema(), futures::stream::iter([Ok::<_, datafusion::error::DataFusionError>(rows.clone())])));
                    meta.files.extend(write_stream(lake, "t", stream, 1000, &[], None).await?);
                }
                lake.cat.commit(vec![(table_key("t"), json(&meta))], &[]).await?;
                Ok::<_, anyhow::Error>(meta.files.len())
            }
        };
        let me = ["me".to_string()];
        assert_eq!(add(8).await?, 8);
        lake.node.pacer.hold(std::time::Duration::from_secs(600)); // (a merge just ran beside the node's statements)
        assert!(!maintain(&lake, "t", &me, "me", false, None).await?, "eight small files: their merge waits");
        assert!(maintain(&lake, "t", &me, "me", true, None).await?, "asked for now (CHECKPOINT): it doesn't wait");
        assert_eq!(lake.cat.get::<TableMeta>(&table_key("t")).await?.unwrap().files.len(), 1);
        assert_eq!(add(15).await?, 16, "the merged file and fifteen small ones");
        assert!(maintain(&lake, "t", &me, "me", false, None).await?, "behind: merged though the rest runs");
        let after = lake.cat.get::<TableMeta>(&table_key("t")).await?.unwrap();
        assert!(after.files.len() < 16 && after.files.iter().map(|f| f.rows).sum::<u64>() == 46, "{:?}", after.files.iter().map(|f| f.rows).collect::<Vec<_>>());
        assert!(lake.node.pacer.times().iter().any(|(k, ran, _)| *k == "merge" && *ran > 0.0), "the merges' time is counted");
        // (two merges of a round, one after the other as beside a load, or at once: each its own files' rows, in the jobs' order)
        let meta = lake.cat.get::<TableMeta>(&table_key("t")).await?.unwrap();
        let (one, rest) = meta.files.split_at(1);
        for a_node in [1, usize::MAX] {
            let jobs = [rest, one].map(|files| Job::new("t", &meta, Kind::Merge { files: files.to_vec(), alone: false }));
            let came = deal_in_turn(&lake, jobs.into(), &me, "me", a_node).await?;
            assert_eq!(came.iter().map(|f| f.rows).collect::<Vec<_>>(), [rest, one].map(|files| files.iter().map(|f| f.rows).sum::<u64>()), "{a_node} at once");
        }
        lake.cat.close().await?;
        std::fs::remove_dir_all(&dir).ok();
        Ok(())
    }


    /// A fold lands on an entry that is as it read it (`folds_as`), whatever a merge, a purge, a bulk write or a commit's
    /// stamps wrote there meanwhile; a change to anything else, or to its mark, has it folded again. A keyed table's
    /// doesn't land beside rows committed to its files meanwhile, nor one whose older versions are positions beside any
    /// change of its files.
    #[test]
    fn a_fold_lands_beside_a_merge_and_a_purge_and_no_other_change() {
        let (mut base, mut keyed, mut shown) = (TableMeta::default(), TableMeta::default(), TableMeta::default());
        [&mut base, &mut keyed, &mut shown].into_iter().for_each(|m| m.tiered = 7);
        [&mut keyed, &mut shown].into_iter().for_each(|m| m.key = vec!["id".into()]);
        shown.publish = vec!["delta".into()];
        let fits = |a: &TableMeta, change: &dyn Fn(&mut TableMeta)| {
            let mut b = a.clone();
            change(&mut b);
            folds_as(a).is_some() && folds_as(a) == folds_as(&b)
        };
        let file = |m: &mut TableMeta| m.files.push(DataFile::default());
        let bulk = |m: &mut TableMeta| { m.files.push(DataFile::default()); m.rows_at = 9; };
        let purged = |m: &mut TableMeta| { m.purges.push((8, 1)); m.garbage.push(("x".into(), 1)); };
        let stamped = |m: &mut TableMeta| { m.at = 9; m.moments.push((9, 1)); };
        assert!([&base, &keyed, &shown].iter().all(|m| fits(m, &purged) && fits(m, &stamped)));
        assert_eq!([&base, &keyed, &shown].map(|m| fits(m, &file)), [true, true, false], "a merge's files");
        assert_eq!([&base, &keyed, &shown].map(|m| fits(m, &bulk)), [true, false, false], "a bulk write's");
        let others: [&dyn Fn(&mut TableMeta); 6] = [&|m| m.tiered = 8, &|m| m.cluster = vec!["id".into()], &|m| m.resets = true, &|m| m.publish = vec!["iceberg".into()], &|m| m.name_since = Some(8), &|m| m.ttl = Some(("at".into(), 5))];
        assert!(others.iter().all(|c| !fits(&base, c) && !fits(&keyed, c)), "anything else");
    }

    /// A round's merge runs outside the lake's lock and takes it only to swap its files in (`maintain`, R1b): it merges
    /// while the lock is held elsewhere (a commit's); a file tiered meanwhile stays beside its output; and a merge whose
    /// files changed meanwhile (a purge's positions) is let go, its file deleted, the table as the change left it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_merge_runs_outside_the_lakes_lock_and_swaps_in_only_what_still_fits() -> Result<()> {
        use datafusion::arrow::array::{ArrayRef, Int64Array};
        use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
        let dir = std::env::temp_dir().join(format!("pondra-unlocked-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let rows = RecordBatch::try_from_iter(vec![("id", std::sync::Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef)])?;
        let add = |table: &'static str, n: usize| {
            let (lake, rows) = (lake.clone(), rows.clone());
            async move {
                let mut meta = lake.cat.get::<TableMeta>(&table_key(table)).await?.unwrap();
                for _ in 0..n {
                    let stream = Box::pin(RecordBatchStreamAdapter::new(rows.schema(), futures::stream::iter([Ok::<_, datafusion::error::DataFusionError>(rows.clone())])));
                    meta.files.extend(write_stream(&lake, table, stream, 1000, &[], None).await?);
                }
                lake.cat.commit(vec![(table_key(table), json(&meta))], &[]).await?;
                Ok::<_, anyhow::Error>(meta)
            }
        };
        let parquet = |meta: &TableMeta, table: &str| walk(&dir.join(format!("data/{}", meta.folder(table)))).into_iter().filter(|p| p.extension().is_some_and(|e| e == "parquet")).count();
        let merged = || lake.node.pacer.times().iter().find(|(k, _, _)| *k == "merge").map_or(0.0, |t| t.1);
        let lock = std::sync::Arc::new(crate::lake_lock::LakeLock::of(&lake));
        let maintained = |table: &'static str| {
            let (lake, lock) = (lake.clone(), lock.clone());
            tokio::spawn(async move { maintain(&lake, table, &["me".to_string()], "me", false, Some(&lock)).await })
        };
        let after = |was: f64| async move {
            for _ in 0..6000 {
                if merged() > was {
                    return;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            panic!("the merge never ran");
        };
        for (table, fold) in [("t", true), ("u", false)] {
            crate::write::create_table(&lake, table, r#"{"columns": [["id", "Int64"]]}"#).await?;
            add(table, 8).await?;
            let (was, held) = (merged(), lock.lock().await); // (a commit holds the lock)
            let task = maintained(table);
            after(was).await; // (merged while the lock was held elsewhere)
            assert!(being_merged(&lake)?.contains(table), "named while it merges outside the lock");
            match fold {
                true => drop(add(table, 1).await?), // (a round's fold, meanwhile: a file more)
                false => {
                    // (a purge's positions in one of the files it read, meanwhile)
                    let mut meta = lake.cat.get::<TableMeta>(&table_key(table)).await?.unwrap();
                    meta.files[0].deleted += 1;
                    lake.cat.commit(vec![(table_key(table), json(&meta))], &[]).await?;
                }
            }
            drop(held);
            let swapped = task.await??;
            assert!(being_merged(&lake)?.is_empty(), "and no longer once it swapped or was let go");
            let meta = lake.cat.get::<TableMeta>(&table_key(table)).await?.unwrap();
            match fold {
                true => {
                    assert!(swapped && meta.files.len() == 2, "the merged file and the one tiered meanwhile: {}", meta.files.len());
                    assert_eq!(meta.files.iter().map(|f| f.rows).sum::<u64>(), 18);
                }
                false => {
                    assert!(!swapped && meta.files.len() == 8 && meta.files[0].deleted == 1, "let go: the table as the purge left it");
                    assert_eq!(parquet(&meta, table), 8, "and the merge's own file deleted");
                }
            }
        }
        lake.cat.close().await?;
        std::fs::remove_dir_all(&dir).ok();
        Ok(())
    }

    /// A keyed table with one cluster column writes its rows sorted by that column, then by its key among equal values, nulls
    /// last (`hilbert::ordered`): the order a file's row groups and its filters' skips rely on.
    #[test]
    fn a_keyed_tables_rows_sort_by_its_cluster_column_then_its_key() -> Result<()> {
        use datafusion::arrow::array::{Array, ArrayRef, Int64Array};
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false), Field::new("c", DataType::Int64, true)]));
        let k: Vec<i64> = (0..1000).map(|i| (i * 37) % 101).collect();
        let c: Vec<Option<i64>> = (0..1000).map(|i: i64| (i % 7 != 0).then_some((i * 13) % 5)).collect();
        let batch = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(k.clone())) as ArrayRef, Arc::new(Int64Array::from(c.clone())) as ArrayRef])?;
        let mut meta = TableMeta::with_columns(vec![("k".into(), "Int64".into()), ("c".into(), "Int64".into())]);
        meta.key = vec!["k".into()];
        meta.cluster = vec!["c".into()];
        let out = crate::hilbert::ordered(vec![batch.slice(0, 300), batch.slice(300, 700)], &meta.cluster, &meta.key)?;
        let out = datafusion::arrow::compute::concat_batches(&out[0].schema(), &out)?;
        let (ok, ck) = (out.column(0).as_any().downcast_ref::<Int64Array>().unwrap(), out.column(1).as_any().downcast_ref::<Int64Array>().unwrap());
        let rows: Vec<(Option<i64>, i64)> = (0..out.num_rows()).map(|i| (ck.is_valid(i).then(|| ck.value(i)), ok.value(i))).collect();
        let key = |(c, k): (Option<i64>, i64)| (c.is_none(), c.unwrap_or(0), k);
        assert!(rows.windows(2).all(|w| key(w[0]) <= key(w[1])), "sorted by c, then k, nulls last");
        let mut given: Vec<(Option<i64>, i64)> = c.into_iter().zip(k).collect();
        let mut got = rows;
        given.sort_unstable();
        got.sort_unstable();
        assert_eq!(got, given, "the same rows out as in");
        Ok(())
    }

    /// A run ends where the memory pool refuses more, and no run fails for want of memory (`in_runs`): eight slices of rows
    /// over a pool whose half holds three of them, with their places, give every row, in three runs, each sorted, and the pool is empty at the end.
    #[tokio::test]
    async fn a_run_ends_where_memory_does() -> Result<()> {
        use datafusion::arrow::array::{Array, Int64Array};
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
        use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
        use futures::TryStreamExt;
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let values = |b: &RecordBatch| -> Vec<i64> { b.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values().to_vec() };
        let batches: Vec<RecordBatch> = (0..8i64)
            .map(|k| RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from_iter_values((0..65_536i64).map(|i| (i * 7919 + k * 101) % 100_003)))]).unwrap())
            .collect();
        let input: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(schema.clone(), futures::stream::iter(batches.clone().into_iter().map(Ok::<_, datafusion::error::DataFusionError>))));
        let mut meta = TableMeta::with_columns(vec![("id".into(), "Int64".into())]);
        meta.cluster = vec!["id".into()];
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(9 << 20)); // (half of it holds three of these batches: 512 KB of values each, and 1 MB for their order)
        let out: Vec<RecordBatch> = in_runs(pool.clone(), 1, &meta, input).try_collect().await?;
        let got: Vec<i64> = out.iter().flat_map(values).collect();
        let mut sorted = got.clone();
        sorted.sort_unstable();
        let mut want: Vec<i64> = batches.iter().flat_map(values).collect();
        want.sort_unstable();
        assert_eq!(sorted, want, "every row, once");
        assert_eq!(got.windows(2).filter(|w| w[0] > w[1]).count(), 2, "three sorted runs");
        assert!(out.iter().all(|b| b.num_rows() <= 65_536), "a run is handed on in slices");
        assert_eq!(pool.reserved(), 0, "the last run's memory is freed with its last slice");
        Ok(())
    }

    /// A bulk write into a table clustered by two columns writes its files in a Hilbert order through both, so a filter on
    /// either skips most row groups: read in its own order and cut in 16 windows, a file's windows span under half of each
    /// column's whole range on average (`write_streams_as` with the table's own cluster columns).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_bulk_write_along_two_columns_skips_by_either() -> Result<()> {
        use datafusion::arrow::array::{ArrayRef, Int64Array};
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
        let dir = std::env::temp_dir().join(format!("pondra-two-columns-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false), Field::new("b", DataType::Int64, false)]));
        let a: Vec<i64> = (0..300_000i64).map(|i| (i * 7919) % 365).collect();
        let b: Vec<i64> = (0..300_000i64).map(|i| (i * 104_729) % 1009).collect();
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(a)) as ArrayRef, Arc::new(Int64Array::from(b)) as ArrayRef])?;
        let mut meta = TableMeta::with_columns(vec![("a".into(), "Int64".into()), ("b".into(), "Int64".into())]);
        meta.cluster = vec!["a".into(), "b".into()];
        let stream: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(schema.clone(), futures::stream::iter([Ok::<_, datafusion::error::DataFusionError>(batch)])));
        let files = write_streams_as(&lake, "t", Some(&meta), [stream], 4_000_000, file_keys(&meta), None).await?;
        let (session, span) = (lake.session_with(1), |v: &[i64]| v.iter().max().unwrap() - v.iter().min().unwrap());
        let (mut spans, mut windows) = ([0i64; 2], 0);
        for f in &files {
            let rows = crate::query::files_once(&lake, &session, &[f], &meta, &schema).await?.collect().await?;
            let rows = datafusion::arrow::compute::concat_batches(&schema, &rows)?;
            let col = |n: &str| rows.column_by_name(n).unwrap().as_any().downcast_ref::<Int64Array>().unwrap().values().to_vec();
            let cols = [col("a"), col("b")];
            for w in 0..16 {
                let (lo, hi) = (w * cols[0].len() / 16, (w + 1) * cols[0].len() / 16);
                for (d, c) in cols.iter().enumerate() {
                    spans[d] += span(&c[lo..hi]);
                }
                windows += 1;
            }
        }
        let mean = |d: usize| spans[d] as f64 / windows as f64;
        assert!(mean(0) < 364.0 / 2.0, "along a: a window spans {:.0} of 364", mean(0));
        assert!(mean(1) < 1008.0 / 2.0, "along b: a window spans {:.0} of 1008", mean(1));
        lake.cat.close().await?;
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    /// A stream written apart (`write_until`, the only one `running`) gives the files it gives written a batch at a time: the same entries
    /// (rows, bytes, stats, bounds, nulls, sizes, sketch), and the same files where its cut is 100,000 rows.
    #[tokio::test]
    async fn a_stream_written_apart_gives_the_files_it_gives_in_turn() -> Result<()> {
        use datafusion::arrow::array::{ArrayRef, Float64Array, Int32Array, Int64Array, StringArray};
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("v", DataType::Float64, true),
            Field::new("s", DataType::Utf8, true),
            Field::new("n", DataType::Int32, true),
        ]));
        // (six batches of 50,000 rows, 1.6 MB each: one of them past `APART`, so a helper is asked for)
        let items = {
            let schema = schema.clone();
            move |fail: bool| -> Vec<datafusion::error::Result<RecordBatch>> {
                let mut items: Vec<_> = (0..6i64)
                    .map(|k| {
                        let (lo, rows) = (k * 50_000, 50_000usize);
                        let columns: Vec<ArrayRef> = vec![
                            Arc::new(Int64Array::from_iter_values(lo..lo + rows as i64)),
                            Arc::new(Float64Array::from_iter((0..rows).map(|i| (i % 9 != 0).then(|| i as f64 / 3.0)))),
                            Arc::new(StringArray::from_iter((0..rows).map(|i| (i % 4 != 0).then(|| format!("s{}", (i as i64 * 13 + k) % 2_000))))),
                            Arc::new(Int32Array::from_iter_values((0..rows).map(|i| (i % 100) as i32))),
                        ];
                        Ok(RecordBatch::try_new(schema.clone(), columns)?)
                    })
                    .collect();
                if fail {
                    items.push(Err(datafusion::error::DataFusionError::Execution("the query stopped".into())));
                }
                items
            }
        };
        let stream = |fail: bool| futures::stream::iter(items(fail)).boxed();
        let dir = std::env::temp_dir().join(format!("pondra-apart-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let stop = std::sync::atomic::AtomicBool::new(false);
        // (a file's entry without its path, which is a new name each time)
        let entries = |files: Vec<DataFile>| -> Vec<String> {
            files
                .into_iter()
                .map(|mut f| {
                    f.path.clear();
                    serde_json::to_string(&f).expect("an entry")
                })
                .collect()
        };
        let whole = entries(write_until(&lake, "t", None, stream(false), (usize::MAX, usize::MAX), &[], &stop, None).await?);
        let apart = entries(write_until(&lake, "u", None, stream(false), (usize::MAX, usize::MAX), &[], &stop, Some(&AtomicUsize::new(1))).await?);
        assert_eq!(whole.len(), 1, "one file");
        assert_eq!(apart, whole, "one file, written apart");
        let cut = entries(write_until(&lake, "v", None, stream(false), (100_000, usize::MAX), &[], &stop, None).await?);
        let apart = entries(write_until(&lake, "w", None, stream(false), (100_000, usize::MAX), &[], &stop, Some(&AtomicUsize::new(1))).await?);
        assert_eq!(cut.len(), 3, "a file per 100,000 rows");
        assert_eq!(apart, cut, "the same files, cut at 100,000 rows");
        lake.cat.close().await?;
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    /// A stream that fails half way, written apart, leaves no file: those put before the error are deleted (`Putting`).
    #[tokio::test]
    async fn a_stream_written_apart_that_fails_half_way_leaves_no_file() -> Result<()> {
        fn parquet_files(d: &std::path::Path) -> usize {
            std::fs::read_dir(d).map_or(0, |entries| {
                entries
                    .filter_map(Result::ok)
                    .map(|e| if e.path().is_dir() { parquet_files(&e.path()) } else { usize::from(e.path().extension().is_some_and(|x| x == "parquet")) })
                    .sum()
            })
        }
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = |k: i64| RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from_iter_values(k * 300_000..(k + 1) * 300_000)) as ArrayRef]).unwrap();
        // (each batch 2.4 MB, so every handful is a batch: a file of 100,000 rows is put before the stream fails)
        let mut items: Vec<datafusion::error::Result<RecordBatch>> = (0..4).map(|k| Ok(batch(k))).collect();
        items.push(Err(datafusion::error::DataFusionError::Execution("the query stopped".into())));
        let dir = std::env::temp_dir().join(format!("pondra-apart-fail-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let stop = std::sync::atomic::AtomicBool::new(false);
        let Err(err) = write_until(&lake, "t", None, futures::stream::iter(items).boxed(), (100_000, usize::MAX), &[], &stop, Some(&AtomicUsize::new(1))).await else { panic!("the stream's error") };
        assert!(format!("{err:#}").contains("the query stopped"), "{err:#}");
        let mut left = usize::MAX;
        for _ in 0..200 {
            left = parquet_files(&dir);
            if left == 0 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await; // (deleted by a task of their own)
        }
        assert_eq!(left, 0, "the files put before the error are deleted");
        lake.cat.close().await?;
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    /// A write under `APART`, or of a stream written in turn, asks for no helper thread (`Encoding::add`).
    #[test]
    fn a_write_under_apart_asks_for_no_helper() {
        assert!(!wants_helpers(true, APART - 1));
        assert!(!wants_helpers(false, 1 << 30));
        assert!(wants_helpers(true, APART));
    }
}
