//! The catalog's key-value store on a node: SlateDB. The leader's writer and a follower's reader of the bucket, their
//! block caches, and the upkeep (the compactor and the garbage collector) that runs beside the writer once the node
//! serves. The only file that names SlateDB; `kv.rs` says what the catalog needs of any store.
use super::snapshot::{self, Changes, Snapshot};
pub(super) use super::{wal_path, WAL};
use super::{Error, Kv, Written};
use crate::store::Store;
use bytes::Bytes;
use futures::future::BoxFuture;
use slatedb::config::{CloseOptions, CompactionWorkerOptions, CompactorOptions, DbReaderOptions, DurabilityLevel, FlushOptions, FlushType, GarbageCollectorDirectoryOptions, GarbageCollectorOptions, ObjectStoreCacheOptions, ReadOptions, ScanOptions, Settings};
use slatedb::{Db, DbReader, DbReaderMode, ErrorKind, WriteBatch, WriteHandle};
use slatedb_common::clock::{SystemClock, SystemClockTicker};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::{AcqRel, Relaxed}};
use std::sync::{Arc, Mutex};
use std::time::Duration;

impl From<slatedb::Error> for Error {
    fn from(e: slatedb::Error) -> Self {
        match e.kind() {
            ErrorKind::Closed(slatedb::CloseReason::Fenced) => Error::fenced(e),
            ErrorKind::Closed(_) => Error::new(true, e),
            _ => Error::new(false, e),
        }
    }
}

/// SlateDB, as the catalog's stores name it (`kv::STORES`). Its fenced writer's error says it
/// "detected newer DB client".
mod log_writer;
pub(in crate::kv) mod log_reader;
#[cfg(test)]
pub(crate) use log_writer::FOLD; // (the log's fold, named by the tests of the catalog's log)

pub(crate) const STORE: super::Backend = super::Backend { name: "slatedb", writer: open_writer, reader: open_reader, view: log_writer::seen, fenced: "newer DB client" };

fn open_writer(store: Store, lake: String, cache_dir: Option<PathBuf>, local: bool, node: Arc<crate::node_state::NodeState>) -> BoxFuture<'static, Result<Arc<dyn Kv>, Error>> {
    Box::pin(async move { Ok(Arc::new(Writer::open(store, &lake, cache_dir, local, node).await?) as Arc<dyn Kv>) })
}

fn open_reader(store: Store, streamed: bool, folder: bool, cache_dir: Option<PathBuf>, poll: Duration) -> BoxFuture<'static, Result<Arc<dyn Kv>, Error>> {
    Box::pin(async move {
        // (a reader of one view, which never polls, or a streamed guest, which follows the log from here (`Catalog::follow`), reads
        // the catalog's snapshot and the log after it: three requests, and one a log file since, where SlateDB's open is about 25,
        // mostly one after another)
        if poll >= crate::store::READER_ONE_SNAPSHOT {
            if let Some(kv) = super::snapshot::opened(&store, folder, cache_dir.clone()).await? {
                return Ok(kv);
            }
        }
        // (a reader that lives follows the log by itself, and asks the bucket for the next file only: `log_reader`)
        if !streamed && poll < crate::store::READER_ONE_SNAPSHOT {
            if let Some(kv) = log_reader::open(store.clone(), folder, cache_dir.clone(), poll).await? {
                return Ok(kv);
            }
        }
        // (a streamed one that falls back to SlateDB's reader polls the bucket as a streamed follower does, not once)
        let poll = match streamed && poll >= crate::store::READER_ONE_SNAPSHOT {
            true => crate::store::READER_POLL,
            false => poll,
        };
        Ok(Arc::new(Reader::open(store, streamed, cache_dir, poll).await?) as Arc<dyn Kv>)
    })
}

/// The number of a WAL file, if `at` is one of the catalog's, by its name and its place.
pub(super) fn wal_id(at: &object_store::path::Path) -> Option<u64> {
    let id = at.filename()?.strip_suffix(".sst")?.parse::<u64>().ok()?;
    (*at == wal_path(id)).then_some(id)
}

/// The name of the put these options are for, if it has one.
fn put_name(opts: &object_store::PutOptions) -> Option<String> { Some(opts.attributes.get(&super::PUT_NAME)?.to_string()) }

/// Puts a file of the log, which only makes one that isn't there. One that is there and is this put's own, by an earlier try whose answer
/// was lost, is the put done: whoever counts the files (`Put`, `Gate`) hears of it as the store does.
async fn put_log(store: &Store, at: &object_store::path::Path, body: object_store::PutPayload, opts: object_store::PutOptions) -> object_store::Result<object_store::PutResult> {
    let name = put_name(&opts);
    let put = store.put_opts(at, body, opts).await;
    if let (Err(object_store::Error::AlreadyExists { .. }), Some(name)) = (&put, name) {
        // (one that can't be looked at stays refused, and the store looks at it again itself)
        if let Ok(Some(own)) = super::put_as(store, at, &name).await {
            return Ok(object_store::PutResult { e_tag: own.e_tag, version: own.version, extensions: Default::default() });
        }
    }
    put
}

/// The WAL files a writer put, by number: its catalog's snapshot's mark (`last`), and where its log ends (`end`).
/// `refused` is the greatest whose put answered an error: that put may have landed all the same (a lost answer), so
/// `last` can be one short of the log's real end (`sure`).
#[derive(Debug, Default)]
pub(super) struct Put {
    tried: AtomicU64,
    last: AtomicU64,
    refused: AtomicU64,
}

impl Put {
    /// Of a writer that goes on from a log whose last file is `last`.
    pub(super) fn after(last: u64) -> Put { Put { tried: AtomicU64::new(last), last: AtomicU64::new(last), refused: AtomicU64::new(0) } }

    /// `id` is on its way: it may land though its answer is lost.
    pub(super) fn trying(&self, id: u64) { self.tried.fetch_max(id, Relaxed); }

    /// The put of `id` answered an error: it may be in the bucket all the same.
    pub(super) fn refused(&self, id: u64) { self.refused.fetch_max(id, Relaxed); }

    /// Has this writer tried to write `id`? One that it hasn't isn't there, as far as it knows.
    pub(super) fn tried(&self, id: u64) -> bool { id <= self.tried.load(Relaxed) }

    /// `id` is in the bucket (said before SlateDB says the writes in it are durable).
    pub(super) fn landed(&self, id: u64) { self.last.fetch_max(id, Relaxed); }

    /// The last that is in the bucket for certain (0: none yet).
    pub(super) fn last(&self) -> u64 { self.last.load(Relaxed) }

    /// The last, when no answer was lost: a file refused after `last` may be in the bucket, so the log may go on past it. None
    /// then, and while one is refused that isn't yet followed by a file that landed.
    pub(super) fn sure(&self) -> Option<u64> { Some(self.last()).filter(|&last| self.refused.load(Relaxed) <= last) }

    /// The last, when every one that was tried is known to be in: no file of this writer is after it, seen or not. None:
    /// an answer was lost or a put refused, so it can't say.
    pub(super) fn end(&self) -> Option<u64> { Some(self.last()).filter(|&last| last > 0 && last == self.tried.load(Relaxed)) }
}

/// What the catalog's log holds after a snapshot's mark (`log_after`).
pub struct Log {
    /// Each key with its new value, or None when it was taken out, in the order the log wrote them.
    pub changes: Changes,
    /// The number of the last file after the mark, or the mark itself when no file came after it.
    pub last: u64,
    /// The bytes of the last file after the mark that isn't empty: None when none came after it.
    pub seed: Option<Bytes>,
    /// The ETag of the file `last` is, as the listing gave it (the mark's own when none came after it; None when the listing
    /// doesn't hold it). A reader checks it, where the file is still the same (`log_reader`).
    pub tag: Option<String>,
}

/// A log file stays in a bucket this long after it was written; readers and writers with no term count on it (ADR-098 point 6,
/// ADR-106 point 2): never to be made shorter.
pub(super) const LOG_KEPT: Duration = Duration::from_secs(60);

/// Most WAL files `log_after` reads: past this many after a snapshot, a reader opens the store instead.
pub const LOG_FILES: usize = 256;

/// How many WAL files `log_after` reads at once.
const LOG_IN_FLIGHT: usize = 32;

/// The most files of the log that one listing shows (S3's page): a log longer than that is listed again, past the mark.
const PAGE: usize = 1000;

/// The catalog's log files as they were listed beside its snapshots (`log_files`), for `log_after`.
pub struct Files {
    found: Vec<object_store::ObjectMeta>,
    told: Option<super::Listed>,
}

impl Files {
    /// Is a commit after `mark` among them?
    pub(super) fn go_on(&self, mark: u64) -> bool { self.found.iter().any(|m| m.size > 0 && wal_id(&m.location).is_some_and(|id| id > mark)) }

    /// Are they the whole log, from its first file on, and at most `LOG_FILES` of them (`snapshot::read`'s no-snapshot start)?
    pub(super) fn whole_from_first(&self) -> bool {
        let ids: Vec<u64> = self.found.iter().filter_map(|m| wal_id(&m.location)).collect();
        ids.contains(&1) && ids.len() <= LOG_FILES
    }
}

/// Lists the catalog's log beside its snapshots, so that a reader waits for both at once. `told` is sent to by `log_after`, so once both are
/// in (`kv::view_then`): a snapshot listed later than the log may hold more than the log's listing shows.
pub async fn log_files(store: &Store, told: Option<super::Listed>) -> Result<Files, Error> {
    use futures::{StreamExt, TryStreamExt};
    let found = store.list(Some(&object_store::path::Path::from(WAL))).take(PAGE).try_collect().await.map_err(|e| Error::new(false, e))?;
    Ok(Files { found, told })
}

/// What the catalog's log changed after WAL file `mark`, in order: each file a flush or a writer's open made, from the file
/// after `mark` on, read whole (`WholeWal`). None when the log cannot be laid over the snapshot: a file after `mark` is
/// missing (SlateDB's collector takes the log's files before the newest manifest's replay point and keeps the one at it,
/// so a file it took after `mark` shows as a hole here), there are more than `LOG_FILES` files or more than `WHOLE_KEPT` bytes of them
/// (`capped`: a reader of one statement, and `log_writer::view`; a reader that keeps its view lists the whole log), or an
/// entry is a merge (the catalog writes none). Errors when a file cannot be read (one collected meanwhile). A log listed just before
/// a snapshot was may lack files the snapshot holds: nothing is after the mark then, and the snapshot is newer than the listing.
pub fn log_after(store: Store, files: Files, mark: u64, capped: bool) -> BoxFuture<'static, Result<Option<Log>, Error>> {
    Box::pin(async move {
        use futures::{StreamExt, TryStreamExt};
        let Files { found, told } = files;
        // (the mark's own file, if the listing holds it: the tag of the last file is its own when none came after the mark)
        let mark_tag = found.iter().find(|m| wal_id(&m.location) == Some(mark)).and_then(|m| m.e_tag.clone());
        let listed: Vec<object_store::ObjectMeta> = match found.len() < PAGE {
            true => found.into_iter().filter(|m| wal_id(&m.location).is_none_or(|id| id > mark)).collect(),
            false => store.list_with_offset(Some(&object_store::path::Path::from(WAL)), &wal_path(mark)).take(if capped { LOG_FILES + 1 } else { usize::MAX }).try_collect().await.map_err(|e| Error::new(false, e))?,
        };
        if let Some(told) = told {
            let _ = told.send(()); // (nobody waits any more: as well)
        }
        // (a file's id is in its name; anything else in the folder means the log is not what it should be)
        let mut files = Vec::with_capacity(listed.len());
        for m in &listed {
            match wal_id(&m.location) {
                Some(id) => files.push((id, m.size)),
                None => return Ok(None),
            }
        }
        let tag = match listed.iter().max_by_key(|m| wal_id(&m.location)) {
            Some(m) => m.e_tag.clone(),
            None => mark_tag,
        };
        // (a folder lists in no order: by id, which is the order the files were written in)
        files.sort_unstable();
        if capped && (files.len() > LOG_FILES || files.iter().map(|(_, size)| *size).sum::<u64>() > WHOLE_KEPT as u64) {
            return Ok(None);
        }
        if files.iter().enumerate().any(|(i, (id, _))| *id != mark + 1 + i as u64) {
            return Ok(None);
        }
        // (a zero-byte file is a writer's fence: it is not read)
        let mut read = read_files(&store, files.iter().filter(|(_, size)| *size > 0).map(|(id, _)| *id).collect()).await?.into_iter();
        let fetched: Vec<(u64, Bytes)> = files.iter().filter_map(|&(id, size)| if size > 0 { read.next() } else { Some((id, Bytes::new())) }).collect();
        let Some(changes) = changes_in(&fetched).await? else { return Ok(None) };
        let last = fetched.last().map_or(mark, |(id, _)| *id);
        let seed = fetched.iter().rev().find(|(_, bytes)| !bytes.is_empty()).map(|(_, bytes)| bytes.clone());
        Ok(Some(Log { changes, last, seed, tag }))
    })
}

/// The log files `ids` (in order), each read whole, `LOG_IN_FLIGHT` at once: each file's number and its bytes, in the same order.
/// A file that is gone is an error (the collector took it meanwhile).
pub(super) async fn read_files(store: &Store, ids: Vec<u64>) -> Result<Vec<(u64, Bytes)>, Error> {
    use futures::{StreamExt, TryStreamExt};
    use object_store::ObjectStoreExt;
    futures::stream::iter(ids)
        .map(|id| {
            let store = store.clone();
            async move {
                let bytes = store.get(&wal_path(id)).await.map_err(|e| Error::new(false, e))?.bytes().await.map_err(|e| Error::new(false, e))?;
                Ok::<_, Error>((id, bytes))
            }
        })
        .buffered(LOG_IN_FLIGHT)
        .try_collect()
        .await
}

/// What the log files `files` (each's number and bytes, in order) change, as `log_after` lays them: None when one entry is a
/// merge (the catalog writes none). An empty file adds nothing.
pub(super) async fn changes_in(files: &[(u64, Bytes)]) -> Result<Option<Changes>, Error> {
    use futures::{StreamExt, TryStreamExt};
    use object_store::ObjectStoreExt;
    // (SlateDB's reader reads the files from a store of their own, holding them under their names)
    let mem: Store = Arc::new(object_store::memory::InMemory::new());
    let ids: Vec<u64> = files.iter().filter(|(_, bytes)| !bytes.is_empty()).map(|(id, _)| *id).collect();
    for (id, bytes) in files.iter().filter(|(_, bytes)| !bytes.is_empty()) {
        mem.put(&wal_path(*id), bytes.clone().into()).await.map_err(|e| Error::new(false, e))?;
    }
    let reader = Arc::new(slatedb::WalReader::new("catalog", mem));
    let read: Vec<Vec<slatedb::RowEntry>> = futures::stream::iter(ids)
        .map(|id| {
            let reader = reader.clone();
            async move {
                let mut it = reader.get(id).iterator().await.map_err(|e| Error::new(false, e))?;
                let mut entries = Vec::new();
                while let Some(entry) = it.next().await.map_err(|e| Error::new(false, e))? {
                    entries.push(entry);
                }
                // (the entries of one file come in the order they were written; by sequence number all the same)
                entries.sort_by_key(|e| e.seq);
                Ok::<_, Error>(entries)
            }
        })
        .buffered(LOG_IN_FLIGHT)
        .try_collect()
        .await?;
    let mut changes = Vec::new();
    for entry in read.into_iter().flatten() {
        match entry.value {
            slatedb::ValueDeletable::Value(v) => changes.push((entry.key, Some(v))),
            slatedb::ValueDeletable::Tombstone => changes.push((entry.key, None)),
            slatedb::ValueDeletable::Merge(_) => return Ok(None),
        }
    }
    Ok(Some(changes))
}

/// The catalog as of the store's own files, with no log: SlateDB's reader opens the store and reads all of it (its log
/// left out, as `streamed` readers have it), with the mark its manifest's replay point is at. The caller lays the log after the
/// mark over it. None when its files hold more than `most` (estimated). What it gives may hold part of
/// the log already, so the log is always listed after it.
pub(super) async fn folded(store: &Store, cache_dir: Option<PathBuf>, most: u64) -> Result<Option<(BTreeMap<Vec<u8>, Bytes>, u64)>, Error> {
    let reader = Reader::open(store.clone(), true, cache_dir, crate::store::READER_ONE_SNAPSHOT).await?;
    let read = async {
        let manifest = reader.r.manifest();
        let mark = manifest.replay_after_wal_id();
        let size: u64 = manifest.l0().iter().map(|f| f.estimate_size()).sum::<u64>() + manifest.compacted().iter().map(|run| run.estimate_size()).sum::<u64>();
        if size > most {
            return Ok::<_, Error>(None);
        }
        let all: BTreeMap<Vec<u8>, Bytes> = collect(reader.r.scan_with_options(b"".to_vec()..vec![0xff], &whole()).await?).await?.into_iter().map(|(k, v)| (k.into_bytes(), v)).collect();
        Ok(Some((all, mark)))
    };
    let got = read.await;
    reader.close().await?;
    got
}

/// The level-0 files a flush waits at, and past which a one-off writer compacts before it lets go (`Kv::crowded`): half.
const L0_MOST: usize = 64;
const CROWDED: usize = L0_MOST / 2;

/// The log's file is written this long after the last when nothing waits for it in the bucket (`Kv::hurry`): commits that
/// enough followers hold are acknowledged by those copies, and share one file a second, where each PUT followed the last at once
/// (five a second at any load, most of what small writes cost).
const LOG_EVERY: Duration = Duration::from_secs(1);

/// The leader's SlateDB writer, with its upkeep: `close` stops the upkeep first, then the writer.
pub(crate) struct Writer {
    db: Db,
    hurried: Arc<Hurry>,
    upkeep: Upkeep,
    blocks: [Blocks; 2],
    wal: Arc<WholeWal>,
    fence: u64, // the log's last file as its open left it: its own empty one (`snapshot`)
    snapshotted: Arc<AtomicU64>, // the log's last file the last snapshot written holds (0 at the open: `unsnapshotted`)
    local: bool, // a folder on this machine: its log is as cheap to read as a snapshot, so no snapshot is due for it
    node: Arc<crate::node_state::NodeState>, // whose: its flushes and upkeep are on its list, and end with it (its `serving` says the upkeep may start)
    tasks: tokio::runtime::Handle, // the runtime SlateDB's tasks run on: the one it was opened on (`ended`)
}

/// A follower's view of the bucket: SlateDB's reader, which follows the manifest and never writes.
pub(crate) struct Reader {
    r: DbReader,
    streamed: bool, // whether its view leaves the log out (`ahead` is for that only)
    /// The whole catalog at a commit the store's manifest doesn't have yet, read from its snapshot and its log (`Kv::ahead`), with
    /// that commit: every read is answered from it until the manifest has the commit.
    pub(super) ahead: Mutex<Option<(u64, Arc<dyn Kv>)>>,
    blocks: [Blocks; 2],
    wal: Arc<WholeWal>,
    tasks: tokio::runtime::Handle, // the runtime SlateDB's tasks run on: the one it was opened on (`ended`)
}

impl Writer {
    /// The catalog as its leader opens it: the bucket's `catalog` database for writing, with its block caches and its
    /// compactor and garbage collector, started once the node serves, each ticking on the bucket's time of the lake at
    /// `lake` (`At::bucket_us`). `local`: a folder, where each write's WAL is flushed at once.
    pub(crate) async fn open(store: Store, lake: &str, cache_dir: Option<PathBuf>, local: bool, node: Arc<crate::node_state::NodeState>) -> Result<Writer, Error> {
        Self::open_telling(store, lake, cache_dir, local, node, Arc::new(tokio::sync::watch::Sender::new(0))).await
    }

    /// `open`, with the newest manifest it writes told to `published` (`Kv::published`). A log writer that opens the store
    /// whole hands over its own sender, so a receiver it gave out before hears the store's manifests too.
    pub(crate) async fn open_telling(store: Store, lake: &str, cache_dir: Option<PathBuf>, local: bool, node: Arc<crate::node_state::NodeState>, published: Arc<tokio::sync::watch::Sender<u64>>) -> Result<Writer, Error> {
        let life = node.life.clone();
        // Poll object storage rarely when idle (that's an idle writer's request bill), but often
        // enough that compaction keeps up with the checkpoints. A one-off writer (a guest that leads) lives for
        // its statement, and runs the compactor only when it tidies (`Catalog::checkpoint_last`, a CHECKPOINT), and waits
        // for it: there each of a compaction's steps (scheduled, picked up by the worker, committed) is looked for
        // every 100 ms, not every 5 s, 5 s and 1 s, so a tidy takes about a second, not 20 (a few dozen more
        // requests, once in 256 writes).
        let compactor_options = Some(match life.one_off() {
            true => {
                let soon = Duration::from_millis(100);
                let worker = CompactionWorkerOptions { compactions_poll_interval: soon, heartbeat_interval: Duration::from_secs(1), ..Default::default() };
                CompactorOptions { poll_interval: soon, commit_compacted_interval: soon, worker: Some(worker), ..Default::default() }
            }
            false => CompactorOptions { poll_interval: Duration::from_secs(5), ..Default::default() },
        });
        // (the compactor and the garbage collector start once the node serves: their first reads
        // were most of a cold start's, C5; `upkeep`)
        let settings = Settings { garbage_collector_options: None, flush_interval: Some(LOG_EVERY), manifest_poll_interval: Duration::from_secs(10), l0_sst_size_bytes: 16 << 20, l0_max_ssts: L0_MOST, l0_max_ssts_per_key: 32, max_unflushed_bytes: 64 << 20, compactor_options: None, object_store_cache_options: object_cache(cache_dir), ..Default::default() };
        // (a flush's blocks stay out of the cache: everything committed is in the overlay already)
        let flushed = slatedb::BlockCachePolicy::default().with_flush_targets(&[slatedb::CacheTarget::Index, slatedb::CacheTarget::Filters]);
        let (cache, blocks) = caches();
        let wal = WholeWal::over_telling(store.clone(), published);
        let open = || Db::builder("catalog", wal.clone() as Store).with_system_clock(Clock::started(node.at(lake).bucket_us())).with_settings(settings.clone()).with_db_cache(cache.clone()).with_block_cache_policy(flushed.clone()).build();
        let db = match wal.opening(open()).await {
            // (a node that started beside this one leads the new lake it made, under a newer term: opened once more here, this
            // writer would put it out, and the first statement sent to it failed. This one gives up, and its node follows that one)
            Err(e) if created_first(&e) && led_by_another(&store, &node).await => return Err(Error::fenced(e)),
            Err(e) if created_first(&e) => wal.opening(open()).await?,
            opened => opened?,
        };
        let fence = wal.put.last();
        wal.publish(db.manifest().id());
        wal.own.on.store(true, std::sync::atomic::Ordering::Release); // (its writes, and its upkeep's, all go through `wal`: `Own`)
        // (the compactor's manifests go through `wal` too, so the leader publishes them as its own: `WholeWal::publish`)
        let upkeep = upkeep(wal.clone() as Store, lake, compactor_options.unwrap_or_default(), collector(local), local, &node);
        Ok(Writer { db, hurried: Default::default(), upkeep, blocks, wal, fence, snapshotted: Default::default(), local, node, tasks: tokio::runtime::Handle::current() })
    }
}

impl Reader {
    /// The catalog as a follower or a reader opens it: the bucket's `catalog` database, followed as it changes every
    /// `poll`. `streamed`: the leader's commit stream lays its changes over this view, so the view skips the WAL.
    pub(crate) async fn open(store: Store, streamed: bool, cache_dir: Option<PathBuf>, poll: Duration) -> Result<Reader, Error> {
        let opts = DbReaderOptions { manifest_poll_interval: poll, skip_wal_replay: streamed, object_store_cache_options: object_cache(cache_dir), ..Default::default() };
        // FollowLatest writes nothing, so readers work with read-only bucket credentials.
        let (cache, blocks) = caches();
        let wal = WholeWal::over(store);
        let open = DbReader::builder("catalog", wal.clone() as Store).with_system_clock(Clock::started(crate::clock::wall_us())).with_reader_mode(DbReaderMode::FollowLatest).with_options(opts).with_db_cache(cache).build();
        // (a streamed view replays no log: nothing to read ahead)
        let r = match streamed {
            true => open.await?,
            false => wal.opening(open).await?,
        };
        Ok(Reader { r, streamed, ahead: Mutex::new(None), blocks, wal, tasks: tokio::runtime::Handle::current() })
    }

    /// What answers a read now, where that isn't the store's manifest (`ahead`).
    async fn ahead_now(&self) -> Result<Option<Arc<dyn Kv>>, Error> {
        let Some((c, all)) = self.ahead.lock().unwrap().clone() else { return Ok(None) };
        if commit_of(self.r.get("c").await?)? < c {
            return Ok(Some(all));
        }
        self.ahead.lock().unwrap().take_if(|(held, _)| *held <= c); // (the manifest has it all: its view goes on from here, and never back)
        Ok(None)
    }
}

// The writer's reads and writes are the leader's: `remote` picks what the bucket holds over the memtable too.
#[async_trait::async_trait]
impl Kv for Writer {
    async fn get(&self, key: &str, remote: bool) -> Result<Option<Bytes>, Error> {
        Ok(match remote {
            true => self.db.get_with_options(key, &ReadOptions::new().with_durability_filter(DurabilityLevel::Remote)).await?,
            false => self.db.get(key).await?,
        })
    }

    async fn scan(&self, range: std::ops::Range<Vec<u8>>, remote: bool) -> Result<BTreeMap<String, Bytes>, Error> {
        let it = match remote {
            true => self.db.scan_with_options(range, &ScanOptions::new().with_durability_filter(DurabilityLevel::Remote)).await?,
            false => self.db.scan(range).await?,
        };
        collect(it).await
    }

    async fn scan_whole(&self, range: std::ops::Range<Vec<u8>>) -> Result<BTreeMap<String, Bytes>, Error> {
        collect(self.db.scan_with_options(range, &whole()).await?).await
    }

    fn is_writer(&self) -> bool {
        true
    }

    fn published(&self) -> Option<tokio::sync::watch::Receiver<u64>> {
        Some(self.wal.published.subscribe())
    }

    async fn write(&self, puts: &[(String, Bytes)], deletes: &[String]) -> Result<Arc<dyn Written>, Error> {
        let handle: Arc<dyn Written> = Arc::new(guarded(self.db.write(batch(puts, deletes))).await?);
        Ok(handle)
    }

    fn hurry(&self) { self.hurried.flush(&self.db, &self.node) }

    async fn checkpoint(&self) -> Result<(), Error> {
        guarded(self.db.flush_with_options(FlushOptions { flush_type: FlushType::MemTable })).await
    }

    fn unfolded(&self) -> u64 {
        self.wal.put.last().saturating_sub(self.db.manifest().replay_after_wal_id())
    }

    fn unsnapshotted(&self) -> u64 {
        match self.local {
            true => 0,
            false => self.wal.put.last().saturating_sub(self.snapshotted.load(Relaxed)),
        }
    }

    fn crowded(&self) -> bool {
        self.db.manifest().l0().len() >= CROWDED
    }

    async fn compact(&self, below: usize, cap: Duration) -> Result<(), Error> {
        if self.db.manifest().l0().len() < below {
            return Ok(()); // (nothing to wait for: the compactor's start and its stop are a second of a far bucket's)
        }
        self.node.serving.send_replace(true); // (the upkeep starts now: `upkeep`)
        let deadline = tokio::time::Instant::now() + cap;
        while tokio::time::Instant::now() < deadline {
            guarded(self.db.refresh_manifest()).await?; // (the compactor's work is in the manifest it wrote)
            if self.db.manifest().l0().len() < below {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        Ok(())
    }

    async fn collect(&self) {
        use futures::StreamExt;
        // (the collector asks for each file's delete by itself, a few at a time: they are held back, and asked for at once)
        let held = self.wal.hold_deletes();
        (self.upkeep.1)().await;
        let gone: Vec<_> = held.taken().into_iter().map(Ok).collect();
        let _ = self.wal.store.delete_stream(futures::stream::iter(gone).boxed()).collect::<Vec<_>>().await; // (one that stays goes the next time)
    }

    async fn snapshot(&self, c: u64, term: u64) -> Result<Option<BoxFuture<'static, Result<u64, Error>>>, Error> {
        // (a log that ends with this writer's fence, an empty file, gets the last commit's record again, as it is: the next one-off writer
        // goes on from the log's last commit (`log_writer`'s seed), and the collector takes all before the fence. The caller holds the
        // commit turn, so no commit lands between the read and the write, for the old record to go over)
        if self.wal.put.last() == self.fence {
            if let Some(record) = self.get("c", false).await? {
                self.write(&[("c".to_string(), record)], &[]).await?;
            }
        }
        // (the last WAL file this writer put: the store's snapshot holds the commits made before the turn is let go, and the
        // log's files after this mark are laid over it, so a commit it holds is neither missed nor taken twice)
        let mark = self.wal.put.last();
        if mark == 0 {
            return Ok(None);
        }
        let still = guarded(self.db.snapshot()).await?;
        let (db, store, wal, snapshotted) = (self.db.clone(), self.wal.store.clone(), self.wal.clone(), self.snapshotted.clone());
        Ok(Some(Box::pin(async move {
            // (the WAL flushed: every commit the store's snapshot holds is in the log now, and a write of a fenced writer fails here)
            guarded(db.flush_with_options(FlushOptions { flush_type: FlushType::Wal })).await?;
            let end = wal.put.sure().ok_or_else(|| Error::new(false, "a log file's answer was lost"))?;
            let scan = async { collect(still.scan_with_options(b"".to_vec()..vec![0xff], &whole()).await?).await };
            let (all, files) = tokio::try_join!(scan, read_files(&store, (mark + 1..=end).collect()))?;
            let changes = changes_in(&files).await?.ok_or_else(|| Error::new(false, "a log file holds a merge"))?;
            // (a log file holds whole values and deletes only, so laying the files in order gives the state at `end`)
            let mut state = Snapshot::new(all.into_iter().map(|(k, v)| (k.into_bytes(), v)).collect());
            state.lay(changes).ok_or_else(|| Error::new(false, "a log's key is not text"))?;
            let all = state.into_all();
            let held = c.max(commit_of(all.get(b"c".as_slice()).cloned())?);
            snapshot::write(&store, snapshot::Name { mark: end, c: held, term }, all, None).await?;
            snapshotted.store(end, Relaxed);
            Ok(held)
        })))
    }

    async fn close(&self) -> Result<(), Error> {
        if ended(&self.tasks).await {
            return Err(stopped_unclosed()); // (nothing to stop or flush: its tasks are gone, and SlateDB's close would wait for them forever)
        }
        self.upkeep.stop().await;
        // (its commits are in the log: what it made since its last `checkpoint` is the next opener's to read there)
        Ok(guarded(self.db.close_with_options(CloseOptions { flush_type: Some(FlushType::Wal) })).await?)
    }

    fn log_end(&self) -> Option<u64> { self.wal.put.end() }
}

impl crate::ledger::Charged for Writer {
    fn held(&self) -> usize {
        self.blocks.iter().map(Blocks::weighted_size).sum::<usize>() + self.wal.held()
    }
}

// A follower's reads are its view of the bucket, plain: everything in it is in the bucket already, so `remote` changes nothing.
#[async_trait::async_trait]
impl Kv for Reader {
    async fn get(&self, key: &str, _remote: bool) -> Result<Option<Bytes>, Error> {
        match self.ahead_now().await? {
            Some(all) => all.get(key, false).await,
            None => Ok(self.r.get(key).await?),
        }
    }

    fn poll(&self, _every: Duration) -> bool {
        // (a streamed view polls the bucket for each manifest since its open, at the interval it was opened with: `open`)
        self.streamed
    }

    async fn ahead(&self) -> Result<(), Error> {
        // (a view that reads the log has what the bucket has: nothing to move to)
        if !self.streamed {
            return Ok(());
        }
        let all = match super::snapshot::opened(&self.wal.store, false, None).await {
            // (more log than one statement's reader takes, as its leaders were killed before they wrote a snapshot of it: read however
            // long it is. Left, a follower started again beside its leader refused its statements 10 s, until the leader's next flush)
            Ok(None) => log_reader::one_view(self.wal.store.clone()).await,
            opened => opened,
        };
        let Ok(Some(all)) = all else { return Ok(()) };
        let c = commit_of(all.get("c", false).await?)?;
        let mut ahead = self.ahead.lock().unwrap();
        if ahead.as_ref().is_none_or(|(held, _)| *held < c) {
            *ahead = Some((c, all));
        }
        Ok(())
    }

    async fn scan(&self, range: std::ops::Range<Vec<u8>>, remote: bool) -> Result<BTreeMap<String, Bytes>, Error> {
        match self.ahead_now().await? {
            Some(all) => all.scan(range, remote).await,
            None => collect(self.r.scan(range).await?).await,
        }
    }

    async fn scan_whole(&self, range: std::ops::Range<Vec<u8>>) -> Result<BTreeMap<String, Bytes>, Error> {
        match self.ahead_now().await? {
            Some(all) => all.scan(range, false).await,
            None => collect(self.r.scan_with_options(range, &whole()).await?).await,
        }
    }

    fn is_writer(&self) -> bool {
        false
    }

    fn heard(&self, at: Option<u64>) {
        self.wal.hear(at)
    }

    async fn write(&self, _puts: &[(String, Bytes)], _deletes: &[String]) -> Result<Arc<dyn Written>, Error> {
        Err(Error::new(false, "read-only node"))
    }

    async fn checkpoint(&self) -> Result<(), Error> {
        Err(Error::new(false, "read-only node"))
    }

    async fn close(&self) -> Result<(), Error> {
        if ended(&self.tasks).await {
            return Err(stopped_unclosed());
        }
        Ok(guarded(self.r.close()).await?)
    }
}

impl crate::ledger::Charged for Reader {
    fn held(&self) -> usize {
        let ahead = self.ahead.lock().unwrap().as_ref().map_or(0, |(_, all)| all.held());
        self.blocks.iter().map(Blocks::weighted_size).sum::<usize>() + self.wal.held() + ahead
    }
}

impl Written for WriteHandle {
    fn durable(&self) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async move {
            match guarded(self.await_durable()).await {
                // (awaited on the store's own runtime: ended, this too is polled for the last time)
                Err(_) if ended(&tokio::runtime::Handle::current()).await => Err(stopped_unclosed()),
                r => r,
            }
        })
    }
}

/// What the leader's garbage collector clears, and when.
/// Every commit is a write-ahead-log object: clear those, and the old manifests and compaction
/// records, every minute once a minute old, not SlateDB's every 10 minutes — thousands would sit
/// in the bucket. (On a bucket that is one more LIST a minute for the compaction records.)
/// (What a reader's checkpoint still needs stays.)
/// On a local disk, where listing costs nothing, the WAL goes every 5 s and the compactor's
/// replaced files a minute on, not five: a minute of WAL is a file per commit (100 MB at 400
/// commits a second), and a disk they filled had no room to flush the catalog, so nothing
/// could ever clear it. (A follower reads the files of a manifest it polled a second ago at most: `store::FOLLOWER_POLL`.)
/// Never a writer's fence (an empty WAL file): it keeps a leader that was cut off, and comes back, from writing that
/// number again (ADR-094). SlateDB's own setting only counts them, for a LIST each time.
/// On a bucket a WAL file is never collected before it is a minute old, whatever `PONDRA_GC_SECS` says: a one-off writer with
/// no term counts on that minute (ADR-098). The interval is as set.
pub(super) fn collector(local: bool) -> GarbageCollectorOptions { collector_of(local, crate::env::secs_given("PONDRA_GC_SECS")) }

/// `collector`, given the setting (`PONDRA_GC_SECS`) as it is read.
fn collector_of(local: bool, gc: Option<Duration>) -> GarbageCollectorOptions {
    let every = |interval: Duration, min_age: Duration| Some(GarbageCollectorDirectoryOptions { interval: Some(interval), min_age, dry_run: false });
    let s = Duration::from_secs;
    let (wal, secs) = (gc.unwrap_or(s(if local { 5 } else { 60 })), gc.unwrap_or(s(60)));
    let wal_age = if local { wal } else { wal.max(LOG_KEPT) };
    let compacted = if local { every(s(10), s(60)) } else { GarbageCollectorOptions::default().compacted_options };
    GarbageCollectorOptions { wal_options: every(wal, wal_age), wal_fence_options: None, manifest_options: every(secs, secs), compactions_options: every(secs, secs), compacted_options: compacted, ..Default::default() }
}

/// The commit a catalog is at, by its key `c`: 0 with none.
pub(super) fn commit_of(c: Option<Bytes>) -> Result<u64, Error> { c.map_or(Ok(0), |c| serde_json::from_slice(&c).map_err(|e| Error::new(false, e))) }

/// One batch for SlateDB: the puts, then the deletes (a key both put and deleted ends deleted, as `Kv::write` says).
fn batch(puts: &[(String, Bytes)], deletes: &[String]) -> WriteBatch {
    // (the values are shared, not copied: `put_bytes`; a key is copied, as `put` copies it)
    let mut batch = WriteBatch::new();
    for (k, v) in puts {
        batch.put_bytes(Bytes::copy_from_slice(k.as_bytes()), v.clone());
    }
    for k in deletes {
        batch.delete(k);
    }
    batch
}

/// A one-off writer's SlateDB (`log_writer`): a database whose files stay in memory, but whose log files its store writes
/// to the lake as they are made. It is opened over the lake's store by `staged`, and holds what its statements wrote.
pub(super) struct Staging {
    db: Db,
    hurried: Arc<Hurry>,
    tasks: tokio::runtime::Handle, // the runtime SlateDB's tasks run on: the one it was opened on (`ended`)
}

/// Writes a database's WAL when a commit asks (`Kv::hurry`), in a task of the node's: one flush on its way, and one behind it that
/// takes all that is written until it begins, however often it is asked for. SlateDB takes its flushes in turn, and each writes a
/// file while commits come: with one asked for by every commit they queued for as long as the load lasted, and whoever waits for
/// one, as a snapshot does, waited behind all of them (under eight writers seven seconds, seven seconds into the load).
#[derive(Default)]
struct Hurry {
    asked: AtomicBool, // one waits for its turn: what is written now goes with it
    turn: tokio::sync::Mutex<()>,
}

impl Hurry {
    /// Its error is dropped: whoever waits for a write hears it there.
    fn flush(self: &Arc<Self>, db: &Db, node: &crate::node_state::NodeState) {
        if self.asked.swap(true, AcqRel) {
            return;
        }
        let (me, db) = (self.clone(), db.clone());
        node.tasks.spawn_node(crate::spawns::Vital::Own, async move { // (a node stopped in a process ends it: ADR-061)
            let _turn = me.turn.lock().await;
            me.asked.swap(false, AcqRel); // (what is written from here on may miss this flush, and asks for the next)
            let _ = guarded(db.flush_with_options(FlushOptions { flush_type: FlushType::Wal })).await;
        });
    }
}

/// The staged database (`Staging`), over `store`, the store that holds its files: the clock as `Writer::open` has it, and
/// no compactor, collector or cache, as a one-off writer never runs them. Its manifest is polled only hourly: nothing else
/// writes the catalog while a one-off writer holds the lake. Its WAL is written only when asked to flush (`Staging::hurry`,
/// `flush`) or at its close, not every millisecond: whoever waits for a write asks (`Kv::hurry`), and what was written until
/// then goes in one file, so a statement's commits are one file of the log (ADR-098, point 3). (A leader whose commits its
/// followers' copies acknowledge, where nothing waits, opens the whole store within a second: `LogWriter::tend`.)
pub(super) async fn staged(store: Store, lake: &str, node: &Arc<crate::node_state::NodeState>) -> Result<Staging, Error> {
    let settings = Settings { flush_interval: None, manifest_poll_interval: Duration::from_secs(3600), l0_sst_size_bytes: 64 << 20, l0_max_ssts: 1_000, l0_max_ssts_per_key: 1_000, max_unflushed_bytes: 1 << 30, compactor_options: None, garbage_collector_options: None, ..Default::default() };
    let db = Db::builder("catalog", store).with_system_clock(Clock::started(node.at(lake).bucket_us())).with_settings(settings).with_db_cache_disabled().build().await?;
    Ok(Staging { db, hurried: Default::default(), tasks: tokio::runtime::Handle::current() })
}

impl Staging {
    /// One batch, written (its handle says when it is durable).
    pub(super) async fn write(&self, puts: &[(String, Bytes)], deletes: &[String]) -> Result<WriteHandle, Error> {
        guarded(self.db.write(batch(puts, deletes))).await
    }

    /// What was written goes to the lake now, without waiting for the caller (`Kv::hurry`): `flush`, in a task of the node's.
    pub(super) fn hurry(&self, node: &Arc<crate::node_state::NodeState>) { self.hurried.flush(&self.db, node) }

    /// Writes the WAL it holds to its store now: everything written so far is in the lake when this returns.
    pub(super) async fn flush(&self) -> Result<(), Error> {
        guarded(self.db.flush_with_options(FlushOptions { flush_type: FlushType::Wal })).await
    }

    /// Flushes its WAL, then closes it. Its tasks gone with no close, there is nothing to flush (`ended`).
    pub(super) async fn close(&self) -> Result<(), Error> {
        if ended(&self.tasks).await {
            return Err(stopped_unclosed());
        }
        guarded(self.db.close_with_options(CloseOptions { flush_type: Some(FlushType::Wal) })).await
    }
}

/// How a read of most of the catalog reads (`Kv::scan_whole`): a megabyte a request, four requests in flight, where a
/// plain scan reads a block a request (4 KB), one at a time. Block by block, at 20,000 tables a follower took 1.7 s to
/// start and a leader 2.8 s; this way 0.2 s and 0.4 s (redesign step 5, piece 12). Each file the read merges holds four
/// pieces in flight at most.
/// A call of the writer's that sends to SlateDB's tasks, its panic on their closed channel taken for what it is: the
/// tasks ended without a close (their runtime dropped under them, as a test's is at its end while a job's run on the
/// queries' runtime still writes), so the store is gone: an error to its caller, and not a closed one (`Error::closed`
/// is a fence, which a writer restarts for: no newer writer is there, and a test's process would run again). SlateDB 0.16
/// panics there (`SafeSender`: "a lifecycle ordering bug"), and a panic in the node's own work stops its process: #1480's
/// unit tests ended so, mid-run, 12-09. Any other panic unwinds on.
async fn guarded<T>(call: impl std::future::Future<Output = Result<T, slatedb::Error>>) -> Result<T, Error> {
    match futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(call)).await {
        Ok(r) => Ok(r?),
        Err(p) if crate::spawns::said(&*p).contains(CLOSED_SEND) => Err(stopped_unclosed()),
        Err(p) => std::panic::resume_unwind(p),
    }
}

/// SlateDB's words for a send to its tasks once they are gone with no close said (`guarded`).
const CLOSED_SEND: &str = "Failed to send message to unbounded channel";

/// Has the runtime the store's tasks run on ended under them, with no close (`guarded`'s case)? A task spawned on an ended
/// runtime is cancelled at once. SlateDB's close then never returns (it waits for a result its dropped tasks never write),
/// so a close asks this first.
async fn ended(tasks: &tokio::runtime::Handle) -> bool {
    tasks.spawn(async {}).await.is_err_and(|e| e.is_cancelled())
}

/// The error of a store whose tasks ended with no close (`guarded`, `ended`): not a closed one, which is a fence.
fn stopped_unclosed() -> Error {
    Error::gone("the catalog's store stopped without being closed (the runtime its tasks ran on ended)")
}

fn whole() -> ScanOptions {
    const AHEAD: usize = 1 << 20;
    const IN_FLIGHT: usize = 4;
    ScanOptions::new().with_read_ahead_bytes(AHEAD).with_max_fetch_tasks(IN_FLIGHT)
}

/// All entries of a scan. The opening of the scan is SlateDB's error as it is (a closed store says so); an error
/// while iterating is never taken for a fence: it stays an error, as it was before the store was behind a trait.
async fn collect(mut it: slatedb::DbIterator) -> Result<BTreeMap<String, Bytes>, Error> {
    let mut all = BTreeMap::new();
    while let Some(kv) = it.next().await.map_err(|e| Error::new(false, e))? {
        all.insert(String::from_utf8(kv.key.to_vec()).map_err(|e| Error::new(false, e))?, kv.value);
    }
    Ok(all)
}

/// The catalog's store as SlateDB reads it, where the size of a write-ahead-log file is asked for with a read of all of
/// it, and the reads of its parts that follow are answered from that. SlateDB reads a WAL file it replays in five calls,
/// one after another: its size, its footer, its info, its index, its blocks; and its own object cache leaves the WAL
/// out. So a new leader's replay (and a reader's) waited five round trips a file, four files at a time: 11-30, in the
/// sim with the bucket 50 ms away, about 2 s of a 7.7 s takeover, for 29 files of a steady load. Read whole, a file is
/// one round trip. SlateDB writes each WAL file once and never changes it, so what is kept is the file; the size itself
/// is always asked of the bucket (a file the collector deleted is gone, not kept). Kept: files of `WHOLE_FILE` at most,
/// `WHOLE_KEPT` bytes in all, each for `WHOLE_FOR`; a bigger file is read as SlateDB asks. Its bytes are the catalog's
/// (`Charged::held`).
///
/// It also carries what the leader's stream says of the catalog's manifests (`Told`), and, on the leader, the newest
/// manifest written (`published`).
///
/// While SlateDB opens the store (`opening`), the log is read ahead of its replay (`read_ahead`), and a file read so says its own size.
#[derive(Debug)]
struct WholeWal {
    store: Store,
    kept: Mutex<std::collections::VecDeque<Kept>>,
    put: Put, // the WAL files written through it
    told: Told,
    own: Arc<Own>,
    published: Arc<tokio::sync::watch::Sender<u64>>, // (shared: a log writer keeps its own, and hands it to the store it opens)
    opening: std::sync::atomic::AtomicBool, // SlateDB's open is under way: a size is answered from `kept` too, which holds `AHEAD` more
    asked: tokio::sync::SetOnce<u64>, // the first log file whose size that open asked for: where its replay begins
    deletes: Arc<Mutex<Option<Vec<object_store::path::Path>>>>, // those held back, while they are (`hold_deletes`)
}

/// The deletes asked of `WholeWal` are held back while this lives: answered as done, and `taken` by who asks the bucket for them.
struct Held<'a>(&'a WholeWal);

impl Held<'_> {
    fn taken(self) -> Vec<object_store::path::Path> { self.0.deletes.lock().unwrap().take().unwrap_or_default() }
}

impl Drop for Held<'_> {
    fn drop(&mut self) { *self.0.deletes.lock().unwrap() = None; }
}

/// A follower's reader polls the bucket every `store::FOLLOWER_POLL` for the manifest after its newest, and reads SlateDB's
/// GC boundary (`gc/manifest.boundary`) beside it: two GETs a second a follower, idle or not, most of an idle 3-node lake's
/// requests (12-02: 4.5 of 8.7 a second). While the leader's stream is up it says which manifest is the newest (`at`,
/// `Kv::heard`), so the next one's GET is answered here, not found, and the boundary as the bucket last answered it
/// (`boundary`: its copy, or not found), until a newer manifest is published (`checked`: the newest when it was last
/// asked). Only the manifest right after `at` is answered so: one the reader is past is asked of the bucket.
#[derive(Debug, Default)]
struct Told {
    live: std::sync::atomic::AtomicBool,
    at: std::sync::atomic::AtomicU64,
    checked: std::sync::atomic::AtomicU64,
    boundary: Mutex<Option<Option<(object_store::ObjectMeta, object_store::Attributes, Bytes)>>>,
}

/// A leader's catalog writes every manifest, compactions file and GC boundary of it through one `WholeWal`: its writer,
/// compactor and collector (`upkeep`). SlateDB polls them all the same when idle: the file after the newest manifest and
/// compactions file, and the boundary beside each (12-02 in the sim: 46 of a lone leader's 82 reads in 30 s idle). While
/// `on`, those are answered here: the file after the newest not found, a boundary as the bucket last answered it, each
/// until `ASK_EVERY` after the bucket last said so, so that a newer leader's files show within it. That only notices
/// sooner: every manifest and compactions file is written only if absent, so a deposed leader's stale view can lose a
/// compaction, never commit one. A write of any of them lets go of the boundaries held (`writes`), so the check SlateDB
/// makes after its own write reads the bucket, and a read under way while one was written keeps nothing. A file a LIST
/// shows is never answered as missing (`listed`): SlateDB reads the last file it lists and lists again while that read
/// says not found, so answering one a follower wrote (its reader's checkpoints) as missing spun it for up to `ASK_EVERY`.
#[derive(Debug, Default)]
struct Own {
    on: std::sync::atomic::AtomicBool,
    newest: Mutex<[Option<(u64, Option<crate::clock::Instant>)>; 2]>, // by kind (`numbered`): the newest, and when the next was seen missing
    boundaries: Mutex<std::collections::HashMap<object_store::path::Path, (crate::clock::Instant, Option<(object_store::ObjectMeta, object_store::Attributes, Bytes)>)>>,
    writes: std::sync::atomic::AtomicU64,
}

const ASK_EVERY: Duration = Duration::from_secs(30); // a leader's answers from `Own` are this old at most

impl Own {
    /// File `id` of `kind` is in the bucket.
    fn found(&self, kind: usize, id: u64) {
        let mut newest = self.newest.lock().unwrap();
        if newest[kind].is_none_or(|(n, _)| n < id) {
            newest[kind] = Some((id, None));
        }
    }

    /// File `id` of `kind` is not: if it is the one after the newest, that is the newest, as of now.
    fn missing(&self, kind: usize, id: u64) {
        let mut newest = self.newest.lock().unwrap();
        match newest[kind] {
            Some((n, _)) if n + 1 != id => {}
            _ if id > 0 => newest[kind] = Some((id - 1, Some(crate::clock::now()))),
            _ => {}
        }
    }

    /// This process wrote file `id` of `kind`: none after it was there.
    fn wrote(&self, kind: usize, id: u64) {
        let mut newest = self.newest.lock().unwrap();
        if newest[kind].is_none_or(|(n, _)| n <= id) {
            newest[kind] = Some((id, Some(crate::clock::now())));
        }
    }

    /// A LIST showed this object: a numbered file listed is found, so its GET, which SlateDB makes of the last file it
    /// lists, is asked of the bucket (a follower's reader writes manifests too, its checkpoints).
    fn listed(&self, m: &object_store::ObjectMeta) {
        if let Some((kind, id)) = numbered(&m.location) {
            self.found(kind, id)
        }
    }

    fn listing(self: &Arc<Self>, listed: futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        let own = self.clone();
        futures::StreamExt::boxed(futures::StreamExt::inspect(listed, move |m| if let Ok(m) = m { own.listed(m) }))
    }

    /// Its answer to a GET, if it has one (`Own`).
    fn answer(&self, at: &object_store::path::Path, opts: &object_store::GetOptions) -> Option<object_store::Result<object_store::GetResult>> {
        if !self.on.load(std::sync::atomic::Ordering::Acquire) {
            return None;
        }
        let (path, source) = (at.to_string(), "this leader wrote the newest".into());
        if let Some((kind, id)) = numbered(at) {
            let next = matches!(self.newest.lock().unwrap()[kind], Some((n, Some(when))) if id == n + 1 && when.elapsed() < ASK_EVERY);
            return (next && plain(opts) && !opts.head && opts.range.is_none()).then_some(Err(object_store::Error::NotFound { path, source }));
        }
        if !gc_boundary(at) || !entire(opts) {
            return None;
        }
        let held = self.boundaries.lock().unwrap().get(at).filter(|(when, _)| when.elapsed() < ASK_EVERY).map(|(_, held)| held.clone())?;
        match (held, opts.if_none_match.as_ref()) {
            (Some((meta, attributes, bytes)), None) => Some(Ok(answer(meta, attributes, bytes))),
            (None, None) => Some(Err(object_store::Error::NotFound { path, source })),
            (Some((meta, ..)), Some(tag)) if meta.e_tag.as_ref() == Some(tag) => Some(Err(object_store::Error::NotModified { path, source })),
            _ => None,
        }
    }
}

/// One of SlateDB's numbered files of the catalog: a manifest (kind 0) or a compactions file (1), and its id.
fn numbered(at: &object_store::path::Path) -> Option<(usize, u64)> {
    let at = at.as_ref();
    let (dir, file) = at.rsplit_once('/').unwrap_or(("", at));
    let (kind, ending) = match dir.rsplit('/').next()? {
        "manifest" => (0, ".manifest"),
        "compactions" => (1, ".compactions"),
        _ => return None,
    };
    Some((kind, file.strip_suffix(ending)?.parse().ok()?))
}

/// One of SlateDB's GC boundaries: `…/gc/<name>.boundary`.
fn gc_boundary(at: &object_store::path::Path) -> bool {
    at.as_ref().ends_with(".boundary") && at.as_ref().rsplit('/').nth(1) == Some("gc")
}

/// A whole object's answer to a GET, from its parts.
fn answer(meta: object_store::ObjectMeta, attributes: object_store::Attributes, bytes: Bytes) -> object_store::GetResult {
    use futures::StreamExt;
    let range = 0..meta.size;
    let payload = object_store::GetResultPayload::Stream(futures::stream::once(async move { Ok(bytes) }).boxed());
    object_store::GetResult { payload, meta, range, attributes, extensions: Default::default() }
}

/// A GET of all of an object, as it is now: no condition, range or version, and not a HEAD.
fn plain(opts: &object_store::GetOptions) -> bool {
    opts.if_match.is_none() && opts.if_none_match.is_none() && opts.if_modified_since.is_none() && opts.if_unmodified_since.is_none() && opts.version.is_none()
}

/// A GET of all of an object as it is now, or unless its etag is still one it names: no other condition, range or
/// version, and not a HEAD.
fn entire(opts: &object_store::GetOptions) -> bool {
    !opts.head && opts.range.is_none() && opts.if_match.is_none() && opts.if_modified_since.is_none() && opts.if_unmodified_since.is_none() && opts.version.is_none()
}

/// SlateDB's GC boundary of the catalog's manifests.
fn boundary(at: &object_store::path::Path) -> bool {
    at.as_ref().ends_with("gc/manifest.boundary")
}

/// A WAL file read whole (`WholeWal`).
#[derive(Debug)]
struct Kept {
    at: object_store::path::Path,
    meta: object_store::ObjectMeta,
    attributes: object_store::Attributes,
    bytes: Bytes,
    when: crate::clock::Instant,
}

const WHOLE_FILE: u64 = 1 << 20; // a WAL file read whole at most this big (`WholeWal`)…
const WHOLE_KEPT: usize = 8 << 20; // …those kept, this many bytes at most…
const WHOLE_FOR: Duration = Duration::from_secs(30); // …each this long: a replay reads a file's parts within a second
const AHEAD: usize = 16 << 20; // the log files read ahead of a replay: this many bytes at most (`read_ahead`)

impl WholeWal {
    fn over(store: Store) -> Arc<WholeWal> { Self::over_telling(store, Arc::new(tokio::sync::watch::Sender::new(0))) }

    /// `over`, telling `published` the newest manifest it writes.
    fn over_telling(store: Store, published: Arc<tokio::sync::watch::Sender<u64>>) -> Arc<WholeWal> {
        Arc::new(WholeWal { store, kept: Mutex::default(), put: Put::default(), told: Told::default(), own: Arc::default(), published, opening: Default::default(), asked: tokio::sync::SetOnce::new(), deletes: Default::default() })
    }

    /// Holds back the deletes asked of it, for as long as what this gives lives.
    fn hold_deletes(&self) -> Held<'_> {
        *self.deletes.lock().unwrap() = Some(Vec::new());
        Held(self)
    }

    /// One of SlateDB's manifests, `…/manifest/<id>.manifest`: its id.
    fn manifest(at: &object_store::path::Path) -> Option<u64> {
        numbered(at).filter(|&(kind, _)| kind == 0).map(|(_, id)| id)
    }

    /// A GET the leader's stream already answered (`Told`), and its answer.
    fn told(&self, at: &object_store::path::Path, opts: &object_store::GetOptions) -> Option<object_store::Result<object_store::GetResult>> {
        use std::sync::atomic::Ordering::Acquire;
        let t = &self.told;
        let heard = t.at.load(Acquire);
        if !t.live.load(Acquire) || heard == 0 {
            return None;
        }
        let (path, source) = (at.to_string(), "the leader's stream says so".into());
        if let Some(id) = WholeWal::manifest(at) {
            return (id == heard + 1).then_some(Err(object_store::Error::NotFound { path, source }));
        }
        if !boundary(at) || opts.head || opts.range.is_some() || t.checked.load(Acquire) != heard {
            return None;
        }
        match (t.boundary.lock().unwrap().clone()?, plain(opts)) {
            (Some((meta, attributes, bytes)), true) => Some(Ok(answer(meta, attributes, bytes))),
            (None, true) => Some(Err(object_store::Error::NotFound { path, source })),
            (Some((meta, ..)), false) => (opts.if_none_match.is_some() && opts.if_none_match == meta.e_tag && opts.if_match.is_none() && opts.version.is_none()).then_some(Err(object_store::Error::NotModified { path, source })),
            (None, false) => None,
        }
    }

    /// What the leader's stream says (`Told`; None: it is down).
    fn hear(&self, at: Option<u64>) {
        use std::sync::atomic::Ordering::Release;
        if let Some(at) = at {
            self.told.at.store(at, Release);
        }
        self.told.live.store(at.is_some(), Release);
    }

    /// A manifest is in the bucket: the newest, if no newer one is (`Kv::published`).
    fn publish(&self, id: u64) {
        self.published.send_if_modified(|newest| (id > *newest).then(|| *newest = id).is_some());
    }

    /// What the bucket answered to a read of GC boundary `at`, begun when the newest manifest heard was `heard` and
    /// `writes` files had been written (`Own`): Some, the boundary or none; None, not modified since etag `tag`. Kept for a
    /// follower as of `heard` (`Told`, the manifests' boundary), and for a leader unless one of its files was written since.
    fn seen(&self, at: &object_store::path::Path, heard: u64, writes: u64, held: Option<Option<(object_store::ObjectMeta, object_store::Attributes, Bytes)>>, tag: Option<&String>) {
        use std::sync::atomic::Ordering::{Acquire, Release};
        let same = |copy: &Option<(object_store::ObjectMeta, object_store::Attributes, Bytes)>| matches!(copy, Some((meta, ..)) if tag.is_some() && meta.e_tag.as_ref() == tag);
        if boundary(at) {
            let mut copy = self.told.boundary.lock().unwrap();
            let current = match &held {
                Some(held) => {
                    *copy = Some(held.clone());
                    true
                }
                None => copy.as_ref().is_some_and(|copy| same(copy)),
            };
            if current {
                self.told.checked.store(heard, Release);
            }
        }
        let mut own = self.own.boundaries.lock().unwrap();
        if self.own.writes.load(Acquire) != writes {
            return; // (one of its files written meanwhile: the answer may be older than the bucket now)
        }
        match held {
            Some(held) => {
                own.insert(at.clone(), (crate::clock::now(), held));
            }
            None => {
                if let Some((when, _)) = own.get_mut(at).filter(|(_, copy)| same(copy)) {
                    *when = crate::clock::now();
                }
            }
        }
    }

    /// One of SlateDB's WAL files: `…/wal/<id>.sst`.
    fn wal(at: &object_store::path::Path) -> bool {
        let at = at.as_ref();
        at.ends_with(".sst") && at.rsplit('/').nth(1) == Some("wal")
    }

    /// The bytes kept.
    fn held(&self) -> usize {
        self.kept.lock().unwrap().iter().map(|k| k.bytes.len()).sum()
    }

    /// The file at `at`, if it was read whole within `WHOLE_FOR` (an older one is let go).
    fn kept(&self, at: &object_store::path::Path) -> Option<(object_store::ObjectMeta, object_store::Attributes, Bytes)> {
        let mut kept = self.kept.lock().unwrap();
        kept.retain(|k| k.when.elapsed() < WHOLE_FOR);
        kept.iter().find(|k| k.at == *at).map(|k| (k.meta.clone(), k.attributes.clone(), k.bytes.clone()))
    }

    fn keep(&self, at: &object_store::path::Path, meta: object_store::ObjectMeta, attributes: object_store::Attributes, bytes: Bytes) {
        let mut kept = self.kept.lock().unwrap();
        kept.retain(|k| k.at != *at && k.when.elapsed() < WHOLE_FOR);
        kept.push_back(Kept { at: at.clone(), meta, attributes, bytes, when: crate::clock::now() });
        let most = if self.opening.load(Relaxed) { WHOLE_KEPT + AHEAD } else { WHOLE_KEPT }; // (nothing read ahead is let go before its replay)
        while kept.iter().map(|k| k.bytes.len()).sum::<usize>() > most {
            kept.pop_front();
        }
    }

    /// Asks the sizes of the log files from the first one SlateDB's open asked about (`asked`) on, `LOG_IN_FLIGHT` at once, so that they
    /// are read whole and kept before its replay comes to them, four at a time. `AHEAD` bytes of them at most; empty files, big ones, and any
    /// that can't be read are left to the replay.
    async fn read_ahead(&self) {
        use futures::{StreamExt, TryStreamExt};
        use object_store::ObjectStoreExt;
        let dir = object_store::path::Path::from(WAL);
        let (listed, first) = tokio::join!(self.store.list(Some(&dir)).try_collect::<Vec<_>>(), self.asked.wait());
        let mut files: Vec<(u64, u64)> = listed.unwrap_or_default().iter().filter_map(|m| Some((wal_id(&m.location)?, m.size))).filter(|(id, size)| id >= first && (1..=WHOLE_FILE).contains(size)).collect();
        files.sort_unstable(); // (a folder lists in no order)
        let mut bytes = 0;
        let ahead = files.into_iter().take_while(|(_, size)| {
            bytes += size;
            bytes <= AHEAD as u64
        });
        futures::stream::iter(ahead).for_each_concurrent(LOG_IN_FLIGHT, |(id, _)| async move { drop(self.head(&wal_path(id)).await) }).await;
    }

    /// `open`, one of SlateDB's opens of the store, with the log read ahead of its replay (`read_ahead`). Done when `open` is; then nothing
    /// is kept, and a file's size is the bucket's to say again.
    async fn opening<T>(&self, open: impl std::future::Future<Output = T>) -> T {
        self.opening.store(true, Relaxed);
        let mut open = std::pin::pin!(open);
        let opened = tokio::select! {
            biased; // (a file that both have at the same instant is kept first)
            () = self.read_ahead() => open.await,
            opened = &mut open => opened,
        };
        self.opening.store(false, Relaxed);
        self.kept.lock().unwrap().clear();
        opened
    }
}

impl std::fmt::Display for WholeWal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { self.store.fmt(f) }
}

#[async_trait::async_trait]
impl object_store::ObjectStore for WholeWal {
    async fn get_opts(&self, at: &object_store::path::Path, opts: object_store::GetOptions) -> object_store::Result<object_store::GetResult> {
        use futures::StreamExt;
        if let Some(told) = self.told(at, &opts) {
            return told;
        }
        if let Some(own) = self.own.answer(at, &opts) {
            return own;
        }
        if let Some((kind, id)) = numbered(at) {
            let got = self.store.get_opts(at, opts).await;
            match &got {
                Ok(_) => self.own.found(kind, id),
                Err(object_store::Error::NotFound { .. }) => self.own.missing(kind, id),
                Err(_) => {}
            }
            return got;
        }
        if gc_boundary(at) && entire(&opts) {
            let (heard, tag, writes) = (self.told.at.load(std::sync::atomic::Ordering::Acquire), opts.if_none_match.clone(), self.own.writes.load(std::sync::atomic::Ordering::Acquire));
            return match self.store.get_opts(at, opts).await {
                Ok(got) => {
                    let (meta, attributes) = (got.meta.clone(), got.attributes.clone());
                    let bytes = got.bytes().await?;
                    self.seen(at, heard, writes, Some(Some((meta.clone(), attributes.clone(), bytes.clone()))), tag.as_ref());
                    Ok(answer(meta, attributes, bytes))
                }
                Err(object_store::Error::NotFound { path, source }) => {
                    self.seen(at, heard, writes, Some(None), tag.as_ref());
                    Err(object_store::Error::NotFound { path, source })
                }
                Err(object_store::Error::NotModified { path, source }) => {
                    self.seen(at, heard, writes, None, tag.as_ref());
                    Err(object_store::Error::NotModified { path, source })
                }
                Err(e) => Err(e),
            };
        }
        if !plain(&opts) || !WholeWal::wal(at) {
            return self.store.get_opts(at, opts).await;
        }
        if !opts.head {
            // (a part of a file read whole, or as asked)
            let Some((meta, attributes, bytes)) = self.kept(at) else { return self.store.get_opts(at, opts).await };
            let range = match opts.range.as_ref().map(|r| r.as_range(meta.size)) {
                None => 0..meta.size,
                Some(Ok(range)) => range,
                Some(Err(_)) => return self.store.get_opts(at, opts).await, // (the bucket's own answer to a range past the end)
            };
            let part = bytes.slice(range.start as usize..range.end as usize);
            let payload = object_store::GetResultPayload::Stream(futures::stream::once(async move { Ok(part) }).boxed());
            return Ok(object_store::GetResult { payload, meta, range, attributes, extensions: Default::default() });
        }
        // Its size: the whole file in its place (a bigger one, its answer's meta, with the rest left unread). While the store opens, a
        // file already read says its own (`read_ahead`).
        let opening = self.opening.load(Relaxed);
        if let Some(id) = wal_id(at).filter(|_| opening) {
            let _ = self.asked.set(id); // (before any wait: the open looks for the log's end from the replay's first file on, in order)
        }
        let (meta, attributes, extensions) = match opening.then(|| self.kept(at)).flatten() {
            Some((meta, attributes, _)) => (meta, attributes, Default::default()),
            None => {
                let whole = self.store.get_opts(at, object_store::GetOptions { extensions: opts.extensions, ..Default::default() }).await?;
                let (meta, attributes, extensions) = (whole.meta.clone(), whole.attributes.clone(), whole.extensions.clone());
                if meta.size <= WHOLE_FILE {
                    self.keep(at, meta.clone(), attributes.clone(), whole.bytes().await?);
                }
                (meta, attributes, extensions)
            }
        };
        let payload = object_store::GetResultPayload::Stream(futures::stream::empty().boxed());
        Ok(object_store::GetResult { payload, meta, range: 0..0, attributes, extensions })
    }
    async fn put_opts(&self, at: &object_store::path::Path, body: object_store::PutPayload, opts: object_store::PutOptions) -> object_store::Result<object_store::PutResult> {
        let log = wal_id(at);
        log.inspect(|&id| self.put.trying(id));
        let put = match log {
            Some(_) => put_log(&self.store, at, body, opts).await,
            None => self.store.put_opts(at, body, opts).await,
        };
        if put.is_err() {
            log.inspect(|&id| self.put.refused(id)); // (an answer lost: it may have landed)
        }
        if numbered(at).is_some() || gc_boundary(at) {
            // (written or not, the boundaries held may be older than the bucket's now: `Own`)
            self.own.writes.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            self.own.boundaries.lock().unwrap().clear();
        }
        match (&put, numbered(at)) {
            (Ok(_), Some((kind, id))) => self.own.wrote(kind, id),
            (Err(object_store::Error::AlreadyExists { .. }), Some((kind, id))) => self.own.found(kind, id),
            _ => {}
        }
        let put = put?;
        log.inspect(|&id| self.put.landed(id));
        if let Some(id) = WholeWal::manifest(at) {
            self.publish(id);
        }
        Ok(put)
    }
    async fn put_multipart_opts(&self, at: &object_store::path::Path, opts: object_store::PutMultipartOptions) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.store.put_multipart_opts(at, opts).await
    }
    fn delete_stream(&self, at: futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>> {
        use futures::StreamExt;
        if self.deletes.lock().unwrap().is_none() {
            return self.store.delete_stream(at);
        }
        let deletes = self.deletes.clone();
        at.map(move |at| {
            if let (Ok(at), Some(held)) = (&at, &mut *deletes.lock().unwrap()) {
                held.push(at.clone());
            }
            at
        })
        .boxed()
    }
    // (a file listed is found: `Own`)
    fn list(&self, prefix: Option<&object_store::path::Path>) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.own.listing(self.store.list(prefix))
    }
    // (forwarded: the store's own offset, not the trait's default that lists everything)
    fn list_with_offset(&self, prefix: Option<&object_store::path::Path>, offset: &object_store::path::Path) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.own.listing(self.store.list_with_offset(prefix, offset))
    }
    async fn list_with_delimiter(&self, prefix: Option<&object_store::path::Path>) -> object_store::Result<object_store::ListResult> {
        let listed = self.store.list_with_delimiter(prefix).await?;
        listed.objects.iter().for_each(|m| self.own.listed(m));
        Ok(listed)
    }
    async fn copy_opts(&self, from: &object_store::path::Path, to: &object_store::path::Path, opts: object_store::CopyOptions) -> object_store::Result<()> {
        self.store.copy_opts(from, to, opts).await
    }
}

/// The catalog's own object cache: on the SSD tier beside the lake's objects when there is one (`cache_dir`), and none
/// without it (SlateDB caches nothing with no root folder). Its folder is scanned once, when the catalog opens, not every
/// hour too: SlateDB's hourly scan outlives the database it was opened with, and holds the cache's open files (up to a
/// thousand) with it, so a process that opened lakes again and again ran out of files (the nightly sim, from 11-23).
/// What this process writes to the cache it counts as it writes; the scan only finds what another process left there.
fn object_cache(cache_dir: Option<PathBuf>) -> ObjectStoreCacheOptions {
    ObjectStoreCacheOptions { root_folder: cache_dir, max_cache_size_bytes: Some(2 << 30), cache_on_flush: true, cache_on_compaction: true, scan_interval: None, ..Default::default() }
}

/// The catalog's blocks kept in memory: 32 MB of data and 32 MB of indexes and filters. SlateDB's
/// own default is 512 and 128 MB, and the leader put every block it flushed in it, so a node under
/// steady writes grew by the catalog's size until it held 640 MB for a cache it hardly reads:
/// everything committed is in the overlay (`mirror`), and an inline segment's rows are read once
/// and kept decoded (`Lake::tail`).
/// The caches are moka's, as SlateDB's own are, but they say what they hold (`Kv::cached`), so
/// a node's own memory doesn't count them (`tools/soak.py`).
fn caches() -> (Arc<dyn slatedb::db_cache::DbCache>, [Blocks; 2]) {
    let (data, meta) = (Blocks::new(32), Blocks::new(32));
    let cache = slatedb::db_cache::SplitCache::new().with_block_cache(Some(Arc::new(data.clone()))).with_meta_cache(Some(Arc::new(meta.clone()))).build();
    (Arc::new(cache), [data, meta])
}

/// One of the catalog's block caches (`caches`): SlateDB's `MokaCache`, whose weight it can say.
#[derive(Clone)]
pub(crate) struct Blocks(moka::future::Cache<slatedb::db_cache::CachedKey, slatedb::db_cache::CachedEntry>);

impl Blocks {
    fn new(mb: u64) -> Self {
        Blocks(moka::future::Cache::builder().weigher(|_, v: &slatedb::db_cache::CachedEntry| v.size() as u32).max_capacity(mb << 20).build())
    }

    /// The bytes it holds now.
    fn weighted_size(&self) -> usize {
        self.0.weighted_size() as usize
    }
}

#[async_trait::async_trait]
impl slatedb::db_cache::DbCache for Blocks {
    async fn get_block(&self, key: &slatedb::db_cache::CachedKey) -> Result<Option<slatedb::db_cache::CachedEntry>, slatedb::Error> { Ok(self.0.get(key).await) }
    async fn get_index(&self, key: &slatedb::db_cache::CachedKey) -> Result<Option<slatedb::db_cache::CachedEntry>, slatedb::Error> { Ok(self.0.get(key).await) }
    async fn get_filter(&self, key: &slatedb::db_cache::CachedKey) -> Result<Option<slatedb::db_cache::CachedEntry>, slatedb::Error> { Ok(self.0.get(key).await) }
    async fn get_stats(&self, key: &slatedb::db_cache::CachedKey) -> Result<Option<slatedb::db_cache::CachedEntry>, slatedb::Error> { Ok(self.0.get(key).await) }
    /// Keeps a copy just as long as what it is charged. SlateDB copies what it puts here itself, but not what a read of one
    /// block, an index or a filter that missed brings in (`fetch_block` and the like come here straight): a slice of what the
    /// client read, whose buffer would stay whole with it.
    async fn insert(&self, key: slatedb::db_cache::CachedKey, value: slatedb::db_cache::CachedEntry) { self.0.insert(key, value.clamp_allocated_size()).await }
    async fn remove(&self, key: &slatedb::db_cache::CachedKey) { self.0.remove(key).await; }
    fn entry_count(&self) -> u64 { self.0.entry_count() }
}

/// SlateDB's clock: its own (`DefaultSystemClock`: the wall at its start, moved on by tokio's clock), but the wall read
/// from the core's (`clock::wall_us`). On a node that is the machine's, as SlateDB's own; in the sim, whose members share
/// one paused clock, a catalog opened later doesn't tick behind the ticks one opened earlier left in the bucket (SlateDB
/// refuses a tick behind its last: a new leader's sequencer failed so, again and again). A leader's catalog, its compactor
/// and its collector start from the lake's bucket's time as the node reckons it (`At::bucket_us`): its machine's, unless
/// its term claim found that more than `terms::OFF_MS` off the bucket's, where a new leader's catalog ticked behind the
/// last leader's (the same refusal, on clocks set apart).
#[derive(Debug)]
struct Clock {
    start: chrono::DateTime<chrono::Utc>,
    at: crate::clock::Instant,
}

impl Clock {
    /// Starting at `wall_us` (microseconds since the epoch), moved on by the core's clock.
    fn started(wall_us: u64) -> Arc<dyn SystemClock> {
        Arc::new(Clock { start: chrono::DateTime::from_timestamp_micros(wall_us as i64).unwrap_or_default(), at: crate::clock::now() })
    }
}

impl SystemClock for Clock {
    fn now(&self) -> chrono::DateTime<chrono::Utc> { self.start + crate::clock::now().duration_since(self.at) }

    fn sleep<'a>(&'a self, d: Duration) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> { Box::pin(tokio::time::sleep(d)) }

    fn ticker<'a>(&'a self, d: Duration) -> SystemClockTicker<'a> { SystemClockTicker::new(self, d) }
}

/// The catalog's compactor and garbage collector, as SlateDB runs them beside a writer, started
/// once the node serves (or after 10 s: a `pondra sql` writer never does), so a cold start waits
/// for neither (C5). A failure in either stops the node, as one in the writer would.
fn upkeep(store: Store, lake: &str, compactor: CompactorOptions, gc: GarbageCollectorOptions, local: bool, node: &Arc<crate::node_state::NodeState>) -> Upkeep {
    let compactor = slatedb::CompactorBuilder::new("catalog", store.clone()).with_system_clock(Clock::started(node.at(lake).bucket_us())).with_options(compactor).build();
    let gc = slatedb::GarbageCollectorBuilder::new("catalog", store.clone()).with_system_clock(Clock::started(node.at(lake).bucket_us())).with_options(gc).build();
    let (c, g, once) = (compactor.clone(), gc.clone(), gc.clone());
    let once: Once = Arc::new(move || {
        let gc = once.clone();
        Box::pin(async move { gc.run_gc_once().await })
    });
    let (life, here, mut serving) = (node.life.clone(), node.clone(), node.serving.subscribe());
    let started = node.tasks.spawn_node(crate::spawns::Vital::Stop, async move {
        let _ = tokio::time::timeout(Duration::from_secs(10), serving.wait_for(|s| *s)).await;
        if local {
            here.tasks.spawn_node(crate::spawns::Vital::Own, unpin(store));
        }
        // (`try_join`, not `join`: the collector never ends, so `join` waited for it and never saw the compactor stop.
        // The first failure of either one ends the wait here, and it takes the failure path below)
        if let Err(e) = tokio::try_join!(started(|| c.run()), g.run()) {
            // (a compactor fenced by a newer leader's is this node's step down, not a failure: it restarts and rejoins
            // as a follower, as a fenced write does. Stopping there left a stale leader that woke gone: harness `fence`)
            let e = crate::store::fatal(e.into(), &*life);
            life.stop(format!("the catalog's compactor or garbage collector failed: {e}"));
        }
    });
    // (SlateDB doesn't export the collector's type, so how the two stop is kept as a future to run)
    let stop = Box::pin(async move {
        let _ = tokio::join!(compactor.stop(), gc.stop());
    });
    Upkeep(Mutex::new(Some((started, stop))), once)
}

/// A part of SlateDB's started, and once more where another's start of it made a new lake's first file of it before this one:
/// SlateDB's first start creates that file (the catalog's manifest, the compactor's list) with no retry on a conflict, where
/// every later write of it refreshes and retries. So the slower of two that open a new lake together failed "version already
/// exists": two leaders' compactors stopped a node (12-20, a train car's first-hour: terms 1 to 3 in its first 1.6 s), and one
/// of six programs that made one folder's lake at the same moment ended with it (12-26). The second start finds the file and
/// claims the next epoch, which fences the other, as any start does.
async fn started<T, F: std::future::Future<Output = Result<T, slatedb::Error>>>(start: impl Fn() -> F) -> Result<T, slatedb::Error> {
    match start().await {
        Err(e) if created_first(&e) => start().await,
        ran => ran,
    }
}

/// SlateDB's words when a numbered file (a manifest, a compactions file) it writes only if absent was written first.
const CREATED_FIRST: &str = "version already exists";

fn created_first(e: &slatedb::Error) -> bool { e.to_string().contains(CREATED_FIRST) }

/// Is the lake on `store` led by a node other than `node`: is its newest term one with an address that `node` didn't claim?
async fn led_by_another(store: &Store, node: &crate::node_state::NodeState) -> bool {
    let newest = crate::terms::latest(store).await.ok().flatten();
    newest.is_some_and(|t| !t.addr.is_empty() && !node.claims.0.lock().unwrap().contains_key(&t.n))
}

/// The garbage collector run once (`Kv::collect`), kept as a function since SlateDB doesn't export its type.
type Once = Arc<dyn Fn() -> BoxFuture<'static, ()> + Send + Sync>;

/// The upkeep, kept so a close can stop it. SlateDB runs the compactor and the collector
/// in tasks of their own, which outlive the future that started them: stopped only with that
/// future, they went on polling a closed lake (or one opened again) for the life of the process.
struct Upkeep(Mutex<Option<(tokio::task::JoinHandle<()>, BoxFuture<'static, ()>)>>, Once);

impl Upkeep {
    /// Stops it, once: the task that starts the two first (so neither starts after this), then both.
    async fn stop(&self) {
        let taken = self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take();
        if let Some((started, stop)) = taken {
            started.abort();
            let _ = started.await;
            stop.await;
        }
    }
}

/// SlateDB's compactor pins the files each compaction replaces with a checkpoint for 15 minutes
/// (for a scan still reading them), whatever the collector is told: under a stream of small
/// commits that is a GB of a local disk, and a small disk it filled stayed full that long. On a
/// local disk every node polls its view at least every second and a scan takes far less than a minute, so
/// such a checkpoint (unnamed, 15 minutes) goes a minute on; the collector then takes its files.
async fn unpin(store: Store) {
    let admin = slatedb::admin::Admin::builder("catalog", store).build();
    loop {
        tokio::time::sleep(Duration::from_secs(10)).await;
        let Ok(checkpoints) = admin.list_checkpoints(None).await else { continue };
        let now = chrono::DateTime::from_timestamp_micros(crate::clock::wall_us() as i64).unwrap_or_default();
        for c in checkpoints {
            let compactor = c.name.is_none() && c.expire_time.is_some_and(|e| e - c.create_time >= chrono::Duration::minutes(15));
            if compactor && now - c.create_time > chrono::Duration::minutes(1) {
                let _ = admin.delete_checkpoint(c.id).await;
            }
        }
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;

    /// A catalog whose SlateDB tasks ended without a close (their runtime dropped under them, as a test's is at its end
    /// while a job's run on the queries' runtime still writes) refuses a write with an error, not a panic: SlateDB panics
    /// on its closed channel, and that panic in the node's own work stopped #1480's unit tests mid-run (12-09). Not a closed
    /// error either: that is a fence, which a writer restarts for. Its close answers with the same error, where SlateDB's
    /// close waits for its gone tasks forever.
    #[test]
    fn a_catalog_whose_tasks_ended_unclosed_refuses_a_write() {
        let store: Store = Arc::new(object_store::memory::InMemory::new());
        let gone = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
        let w = gone.block_on(async { Writer::open(store, "memory://t", None, false, crate::node_state::NodeState::unhosted()).await }).unwrap();
        gone.block_on(async { w.write(&[("before".into(), Bytes::from_static(b"v"))], &[]).await }).expect("written while its tasks run");
        drop(gone); // (its tasks with it, and no close)
        let here = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        here.block_on(async move {
            let wrote = tokio::time::timeout(Duration::from_secs(10), w.write(&[("after".into(), Bytes::from_static(b"v"))], &[])).await.expect("an answer, not a wait");
            let e = wrote.err().expect("refused");
            assert!(!e.closed() && e.is_gone() && e.to_string().contains("stopped without being closed"), "{e}");
            // (12-10 audit L9: its close answers too, with the same error, where SlateDB's close waited for its gone tasks forever)
            let closed = tokio::time::timeout(Duration::from_secs(10), w.close()).await.expect("an answer, not a wait");
            let e = closed.err().expect("refused");
            assert!(!e.closed() && e.to_string().contains("stopped without being closed"), "{e}");
            drop(w);
        });
    }

    /// The block caches hold what they are charged, not the buffers the client read a block, an index and a filter into: once
    /// the reader is gone, the caches alone are left, and none of the buffers is.
    #[tokio::test]
    async fn the_block_caches_hold_what_they_are_charged() -> anyhow::Result<()> {
        use futures::TryStreamExt;
        use object_store::{ObjectStore, ObjectStoreExt};
        struct Buffer(Bytes, #[allow(dead_code)] Arc<()>); // (the client's: its `Arc` says whether anything still holds it)
        impl AsRef<[u8]> for Buffer {
            fn as_ref(&self) -> &[u8] { &self.0 }
        }
        let bucket: Store = Arc::new(object_store::memory::InMemory::new());
        let db = Db::builder("catalog", bucket.clone()).with_settings(Settings { compactor_options: None, garbage_collector_options: None, ..Default::default() }).build().await?;
        for i in 0..2_000 {
            db.put(format!("k{i:05}"), vec![7; 100]).await?;
        }
        db.flush_with_options(FlushOptions { flush_type: FlushType::MemTable }).await?;
        db.close().await?;
        let held = Arc::new(());
        let files: Vec<_> = bucket.list(None).try_collect().await?;
        for f in &files {
            let bytes = bucket.get(&f.location).await?.bytes().await?;
            bucket.put(&f.location, Bytes::from_owner(Buffer(bytes, held.clone())).into()).await?; // (a range of it is a slice of it)
        }
        let (cache, blocks) = caches();
        let reader = DbReader::builder("catalog", bucket.clone()).with_reader_mode(DbReaderMode::FollowLatest).with_db_cache(cache).build().await?;
        assert_eq!(reader.get("k01000").await?.as_deref(), Some(&[7; 100][..]));
        reader.close().await?;
        drop(reader);
        for f in &files {
            bucket.delete(&f.location).await?;
        }
        for b in &blocks {
            b.0.run_pending_tasks().await;
            assert!(b.weighted_size() > 0, "a block, and its index or filter, are kept");
        }
        assert_eq!(Arc::strong_count(&held), 1, "the buffers are let go of");
        Ok(())
    }

    /// Two compactors starting together on a new lake both find no compactions file, and both create one: SlateDB's
    /// plain run fails the second "version already exists" (which stopped a leader on 12-20). `started` starts it
    /// again, and that start fences the other, as a later start always does. A store holds the first two listings of the
    /// compactions folder until both are made.
    #[tokio::test]
    async fn two_compactors_starting_together_on_a_new_lake_both_start() -> anyhow::Result<()> {
        async fn pair() -> anyhow::Result<(slatedb::compactor::Compactor, slatedb::compactor::Compactor)> {
            let store: Store = Arc::new(Together::over("compactions"));
            let settings = Settings { compactor_options: None, garbage_collector_options: None, ..Default::default() };
            Db::builder("catalog", store.clone()).with_settings(settings).build().await?.close().await?;
            let built = || slatedb::CompactorBuilder::new("catalog", store.clone()).build();
            Ok((built(), built()))
        }
        let (a, b) = pair().await?;
        let plain = tokio::time::timeout(Duration::from_secs(10), futures::future::select(Box::pin(a.run()), Box::pin(b.run()))).await;
        let failed = match plain {
            Ok(futures::future::Either::Left((ran, _)) | futures::future::Either::Right((ran, _))) => ran.err().map(|e| e.to_string()),
            Err(_) => None,
        };
        assert!(failed.as_ref().is_some_and(|e| e.contains(CREATED_FIRST)), "the race made: {failed:?}");
        let _ = tokio::join!(a.stop(), b.stop());
        let (a, b) = pair().await?;
        let again = tokio::time::timeout(Duration::from_secs(3), futures::future::try_join(started(|| a.run()), started(|| b.run()))).await;
        if let Ok(Err(e)) = &again {
            // (the second start claims the next epoch, which fences the other: a fenced compactor's node steps down, `upkeep`)
            assert!(matches!(e.kind(), ErrorKind::Closed(slatedb::CloseReason::Fenced)), "{e}");
        }
        let _ = tokio::join!(a.stop(), b.stop());
        Ok(())
    }

    /// Two programs that make one new lake at the same moment both find no manifest, and both create the first: the slower
    /// opens it once more, and both have the catalog, one of them fenced.
    #[tokio::test]
    async fn two_writers_opening_a_new_lake_together_both_open_it() -> anyhow::Result<()> {
        let two = |store: Store| async move {
            let open = || { let store = store.clone(); async move { Writer::open(store, "new", None, true, crate::node_state::NodeState::unhosted()).await } };
            tokio::time::timeout(Duration::from_secs(20), async { tokio::join!(open(), open()) }).await
        };
        let (a, b) = two(Arc::new(Together::over("manifest"))).await?;
        for opened in [&a, &b] {
            // (the second open claims the next epoch: the first may hear of it before it is done)
            assert!(opened.as_ref().err().is_none_or(|e| crate::kv::says_fenced(&e.to_string())), "{:?}", opened.as_ref().err().map(|e| e.to_string()));
        }
        assert!(a.is_ok() || b.is_ok(), "one has the catalog");
        Ok(())
    }

    /// Two nodes that make one new lake at the same moment, each under a term of its own: whichever makes the catalog's first file,
    /// the newer term's node has the catalog, and the older one's never puts it out (a cluster's first statement failed, 12-27).
    #[tokio::test]
    async fn the_older_term_never_puts_out_the_newer_as_they_make_a_new_lake() -> anyhow::Result<()> {
        for _ in 0..20 {
            let store: Store = Arc::new(Together::over("manifest"));
            let nodes = [crate::node_state::NodeState::unhosted(), crate::node_state::NodeState::unhosted()];
            for (n, node) in (1..).zip(&nodes) {
                crate::terms::claim(&store, n, &format!("node-{n}:8080"), node.at("new")).await?.expect("the next term");
            }
            let open = |i: usize| Writer::open(store.clone(), "new", None, true, nodes[i].clone());
            let (older, newer) = tokio::time::timeout(Duration::from_secs(20), async { tokio::join!(open(0), open(1)) }).await?;
            assert!(older.as_ref().err().is_none_or(Error::is_fenced), "{:?}", older.err().map(|e| e.to_string()));
            let newer = newer?;
            newer.write(&[("k".to_string(), Bytes::from_static(b"1"))], &[]).await?;
            newer.db.flush().await?;
        }
        Ok(())
    }

    /// An in-memory bucket whose first two listings of one folder, each read as it is asked for, wait for each other: two starts
    /// both find the folder empty.
    #[derive(Debug)]
    struct Together(object_store::memory::InMemory, std::sync::atomic::AtomicUsize, Arc<tokio::sync::Barrier>, &'static str);

    impl Together {
        fn over(folder: &'static str) -> Self { Self(Default::default(), Default::default(), Arc::new(tokio::sync::Barrier::new(2)), folder) }
    }

    impl std::fmt::Display for Together {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { self.0.fmt(f) }
    }

    #[async_trait::async_trait]
    impl object_store::ObjectStore for Together {
        async fn put_opts(&self, at: &object_store::path::Path, put: object_store::PutPayload, opts: object_store::PutOptions) -> object_store::Result<object_store::PutResult> { self.0.put_opts(at, put, opts).await }
        async fn put_multipart_opts(&self, at: &object_store::path::Path, opts: object_store::PutMultipartOptions) -> object_store::Result<Box<dyn object_store::MultipartUpload>> { self.0.put_multipart_opts(at, opts).await }
        async fn get_opts(&self, at: &object_store::path::Path, opts: object_store::GetOptions) -> object_store::Result<object_store::GetResult> { self.0.get_opts(at, opts).await }
        fn delete_stream(&self, at: futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>> { self.0.delete_stream(at) }
        fn list(&self, prefix: Option<&object_store::path::Path>) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
            use futures::StreamExt;
            let listed = self.0.list(prefix);
            if !prefix.is_some_and(|p| p.as_ref().ends_with(self.3)) || self.1.fetch_add(1, std::sync::atomic::Ordering::SeqCst) >= 2 {
                return listed;
            }
            let both = self.2.clone();
            futures::stream::once(async move { both.wait().await; listed }).flatten().boxed()
        }
        async fn list_with_delimiter(&self, prefix: Option<&object_store::path::Path>) -> object_store::Result<object_store::ListResult> { self.0.list_with_delimiter(prefix).await }
        async fn copy_opts(&self, from: &object_store::path::Path, to: &object_store::path::Path, opts: object_store::CopyOptions) -> object_store::Result<()> { self.0.copy_opts(from, to, opts).await }
    }

    /// A leader answers SlateDB's idle polls from what it wrote and last read (`Own`): the file after the newest manifest or
    /// compactions file not found, a GC boundary as the bucket last said, each for 30 s at most, and a boundary afresh once
    /// one of those files is written. Each step changes the bucket behind its back, so an answer of its own shows as the
    /// older one. A reader (not `on`) asks the bucket every time.
    #[tokio::test(start_paused = true)]
    async fn a_leader_answers_its_idle_polls_from_what_it_wrote_and_asks_again_within_30_s() -> anyhow::Result<()> {
        use object_store::{GetOptions, ObjectStore, ObjectStoreExt, PutPayload};
        let bucket: Store = Arc::new(object_store::memory::InMemory::new());
        let wal = WholeWal::over(bucket.clone());
        wal.own.on.store(true, std::sync::atomic::Ordering::Release);
        let path = |p: &str| object_store::path::Path::from(format!("catalog/{p}"));
        let file = |n: u64| path(&format!("manifest/{n:020}.manifest"));
        let behind = |p: object_store::path::Path, v: &'static [u8]| {
            let bucket = bucket.clone();
            async move { bucket.put(&p, PutPayload::from_static(v)).await.unwrap().e_tag }
        };
        let missing = |r: object_store::Result<object_store::GetResult>| matches!(r, Err(object_store::Error::NotFound { .. }));
        assert!(missing(wal.get(&file(2)).await), "manifest 2 isn't there yet (the bucket says)");
        behind(file(2), b"m2").await;
        assert!(missing(wal.get(&file(2)).await), "the bucket said so just now: its own answer");
        tokio::time::advance(Duration::from_secs(31)).await;
        assert_eq!(wal.get(&file(2)).await?.bytes().await?, "m2", "30 s on, it asks the bucket again");
        wal.put_opts(&file(3), PutPayload::from_static(b"m3"), object_store::PutMode::Create.into()).await?;
        behind(file(4), b"m4").await;
        assert!(missing(wal.get(&file(4)).await), "it wrote manifest 3 itself: none after it, for now");
        // A file listed is in the bucket, whoever wrote it (a follower's checkpoint): SlateDB reads the newest listed, and
        // reads again while it is missing, so an answer of its own spun on LIST for up to 30 s (harness flows, 12-03).
        let listed: Vec<_> = futures::TryStreamExt::try_collect(wal.list(Some(&path("manifest")))).await?;
        assert_eq!(listed.last().map(|m| m.location.clone()), Some(file(4)));
        assert_eq!(wal.get(&file(4)).await?.bytes().await?, "m4", "listed: read from the bucket");
        behind(file(6), b"m6").await;
        let offset: Vec<_> = futures::TryStreamExt::try_collect(wal.list_with_offset(Some(&path("manifest")), &file(4))).await?;
        assert_eq!(offset.last().map(|m| m.location.clone()), Some(file(6)));
        assert_eq!(wal.get(&file(6)).await?.bytes().await?, "m6", "listed from an offset: read from the bucket");
        let fence = path("gc/compactions.boundary");
        let e1 = behind(fence.clone(), b"1").await;
        assert_eq!(wal.get(&fence).await?.bytes().await?, "1", "the bucket's boundary");
        let e2 = behind(fence.clone(), b"2").await;
        assert_eq!(wal.get(&fence).await?.bytes().await?, "1", "its copy of it");
        let unless = |tag: &Option<String>| GetOptions { if_none_match: tag.clone(), ..Default::default() };
        assert!(matches!(wal.get_opts(&fence, unless(&e1)).await, Err(object_store::Error::NotModified { .. })), "its copy, not modified");
        wal.put_opts(&path("compactions/00000000000000000005.compactions"), PutPayload::from_static(b"c5"), object_store::PutMode::Create.into()).await?;
        assert_eq!(wal.get_opts(&fence, unless(&e1)).await?.bytes().await?, "2", "a file of its own written: the bucket's boundary again");
        assert!(matches!(wal.get_opts(&fence, unless(&e2)).await, Err(object_store::Error::NotModified { .. })), "…and its copy of that");
        let reader = WholeWal::over(bucket.clone());
        assert!(missing(reader.get(&file(5)).await));
        behind(file(5), b"m5").await;
        assert_eq!(reader.get(&file(5)).await?.bytes().await?, "m5", "a reader asks the bucket every time");
        Ok(())
    }

    /// A follower's copy of the GC boundary holds while the bucket says it is unchanged. SlateDB asks for the boundary with
    /// the etag of its last answer once it has one, so a copy kept only from plain GETs was never asked again after the
    /// first newer manifest: every poll read the bucket. Each step changes the bucket behind the copy's back, so an answer
    /// from the copy shows as the older one.
    #[tokio::test]
    async fn a_followers_boundary_copy_holds_while_the_bucket_says_it_is_unchanged() -> anyhow::Result<()> {
        use object_store::{GetOptions, ObjectStore, ObjectStoreExt, PutPayload};
        let bucket: Store = Arc::new(object_store::memory::InMemory::new());
        let (wal, at) = (WholeWal::over(bucket.clone()), object_store::path::Path::from("catalog/gc/manifest.boundary"));
        let unless = |tag: &Option<String>| GetOptions { if_none_match: tag.clone(), ..Default::default() };
        let put = |n: &'static [u8]| {
            let (bucket, at) = (bucket.clone(), at.clone());
            async move { bucket.put(&at, PutPayload::from_static(n)).await.unwrap().e_tag }
        };
        let e3 = put(b"3").await;
        wal.hear(Some(5));
        assert_eq!(wal.get_opts(&at, GetOptions::default()).await?.bytes().await?, "3", "read of the bucket");
        let e4 = put(b"4").await;
        assert!(matches!(wal.get_opts(&at, unless(&e3)).await, Err(object_store::Error::NotModified { .. })), "manifest 5 still the newest: the copy answers");
        wal.hear(Some(6));
        assert_eq!(wal.get_opts(&at, unless(&e3)).await?.bytes().await?, "4", "a newer manifest: the bucket answers");
        wal.hear(Some(7));
        assert!(matches!(wal.get_opts(&at, unless(&e4)).await, Err(object_store::Error::NotModified { .. })), "the bucket's own not modified");
        put(b"5").await;
        assert!(matches!(wal.get_opts(&at, unless(&e4)).await, Err(object_store::Error::NotModified { .. })), "its copy, as of manifest 7, answers");
        wal.hear(None);
        assert_eq!(wal.get_opts(&at, unless(&e4)).await?.bytes().await?, "5", "the stream down: the bucket answers");
        Ok(())
    }

    /// The files of the catalog's object cache that this process holds open (`/proc/self/fd`).
    fn open_under(dir: &std::path::Path) -> usize {
        let fds = std::fs::read_dir("/proc/self/fd").into_iter().flatten().flatten();
        fds.filter(|fd| std::fs::read_link(fd.path()).is_ok_and(|to| to.starts_with(dir))).count()
    }

    /// A catalog closed lets go of its object cache's files. SlateDB's rescan of the cache folder (every hour) outlived
    /// the database it was opened with and held its open files with it, so a process that opened lakes again and again
    /// (the library form, the sim's guests) kept a few more files each time, until it could open none (the nightly sim).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_closed_catalog_keeps_none_of_its_cache_files_open() -> anyhow::Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-cache-files-{}", uuid::Uuid::new_v4()));
        let (bucket, cache) = (dir.join("bucket"), dir.join("cache"));
        std::fs::create_dir_all(&bucket)?;
        let store: Store = Arc::new(pondra_platform::folders::Local(object_store::local::LocalFileSystem::new_with_prefix(&bucket)?));
        let mut held = vec![];
        for round in 0..3 {
            let w = Writer::open(store.clone(), "memory://t", Some(cache.clone()), false, crate::node_state::NodeState::unhosted()).await?;
            w.write(&[(format!("k/{round}"), Bytes::from_static(b"v"))], &[]).await?.durable().await?;
            w.checkpoint().await?; // (into a file of the catalog's, which the cache keeps)
            w.close().await?;
            let r = Reader::open(store.clone(), false, Some(cache.clone()), Duration::from_secs(1)).await?;
            assert_eq!(r.scan(b"k/".to_vec()..b"k0".to_vec(), false).await?.len(), round + 1, "round {round}: what was written is read");
            held.push(open_under(&cache)); // (the reader's files, before it closes)
            r.close().await?;
        }
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while open_under(&cache) > 0 && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(held.iter().any(|&n| n > 0), "the readers read through the cache, holding {held:?} of its files");
        assert_eq!(open_under(&cache), 0, "closed, the catalogs hold none of the cache's files (open while reading: {held:?})");
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    /// On a bucket a WAL file is kept a minute, whatever the setting says, and the interval is as set; a local folder keeps
    /// what the setting says, as it did (`collector_of`).
    #[test]
    fn a_bucket_keeps_a_wal_file_a_minute_at_least() {
        let wal = |local, gc| {
            let o = collector_of(local, gc).wal_options.expect("a WAL collector");
            (o.interval, o.min_age)
        };
        assert_eq!(wal(false, None), (Some(Duration::from_secs(60)), Duration::from_secs(60)), "a bucket's default");
        assert_eq!(wal(false, Some(Duration::from_secs(5))), (Some(Duration::from_secs(5)), Duration::from_secs(60)), "a short setting: the interval, not the age");
        assert_eq!(wal(false, Some(Duration::from_secs(300))), (Some(Duration::from_secs(300)), Duration::from_secs(300)), "a long one is kept as set");
        assert_eq!(wal(true, None), (Some(Duration::from_secs(5)), Duration::from_secs(5)), "a local folder's default");
        assert_eq!(wal(true, Some(Duration::from_secs(2))), (Some(Duration::from_secs(2)), Duration::from_secs(2)), "a local folder: as set");
    }

    use futures::stream::BoxStream;
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use object_store::{CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, PutMultipartOptions, PutOptions, PutPayload, PutResult};

    /// A store whose log PUTs take `pause` each, and whose answer to the `lose`th one is an error once its file has landed (0: none
    /// is lost): SlateDB's retry would find its own file there. Its log GETs take `get_pause` each, and are counted: in all, and the
    /// most in flight at once.
    #[derive(Debug)]
    struct Wal {
        inner: InMemory,
        pause: Duration,
        puts: AtomicU64,
        lose: u64,
        get_pause: Duration,
        gets: AtomicU64,
        flight: AtomicU64,
        most: AtomicU64,
    }

    impl std::fmt::Display for Wal {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "a store whose log files come slowly, or lose an answer") }
    }

    #[async_trait::async_trait]
    impl object_store::ObjectStore for Wal {
        async fn put_opts(&self, at: &Path, body: PutPayload, opts: PutOptions) -> object_store::Result<PutResult> {
            if wal_id(at).is_none() {
                return self.inner.put_opts(at, body, opts).await;
            }
            tokio::time::sleep(self.pause).await;
            let put = self.inner.put_opts(at, body, opts).await;
            let n = self.puts.fetch_add(1, Relaxed) + 1;
            match put {
                Ok(_) if n == self.lose => Err(object_store::Error::Generic { store: "a test", source: "the answer was lost".into() }),
                put => put,
            }
        }
        async fn put_multipart_opts(&self, at: &Path, opts: PutMultipartOptions) -> object_store::Result<Box<dyn MultipartUpload>> { self.inner.put_multipart_opts(at, opts).await }
        async fn get_opts(&self, at: &Path, opts: GetOptions) -> object_store::Result<GetResult> {
            if wal_id(at).is_none() {
                return self.inner.get_opts(at, opts).await;
            }
            self.gets.fetch_add(1, Relaxed);
            let now = self.flight.fetch_add(1, Relaxed) + 1;
            self.most.fetch_max(now, Relaxed);
            tokio::time::sleep(self.get_pause).await;
            let got = self.inner.get_opts(at, opts).await;
            self.flight.fetch_sub(1, Relaxed);
            got
        }
        fn delete_stream(&self, at: BoxStream<'static, object_store::Result<Path>>) -> BoxStream<'static, object_store::Result<Path>> { self.inner.delete_stream(at) }
        fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> { self.inner.list(prefix) }
        fn list_with_offset(&self, prefix: Option<&Path>, offset: &Path) -> BoxStream<'static, object_store::Result<ObjectMeta>> { self.inner.list_with_offset(prefix, offset) }
        async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> { self.inner.list_with_delimiter(prefix).await }
        async fn copy_opts(&self, from: &Path, to: &Path, opts: CopyOptions) -> object_store::Result<()> { self.inner.copy_opts(from, to, opts).await }
    }

    fn counted_log(pause: Duration, lose: u64, get_pause: Duration) -> Arc<Wal> {
        Arc::new(Wal { inner: InMemory::new(), pause, puts: AtomicU64::new(0), lose, get_pause, gets: AtomicU64::new(0), flight: AtomicU64::new(0), most: AtomicU64::new(0) })
    }

    fn slow_log(pause: Duration, lose: u64) -> Store { counted_log(pause, lose, Duration::ZERO) }

    /// The log's files in the bucket, by number, each with its size.
    async fn wal_files(store: &Store) -> anyhow::Result<Vec<(u64, u64)>> {
        use futures::TryStreamExt;
        let listed: Vec<ObjectMeta> = store.list(Some(&Path::from(WAL))).try_collect().await?;
        let mut files: Vec<(u64, u64)> = listed.iter().filter_map(|m| Some((wal_id(&m.location)?, m.size))).collect();
        files.sort_unstable();
        Ok(files)
    }

    /// The snapshots there, by mark, newest last, each with its object's bytes.
    async fn snapshots_by_mark(store: &Store) -> anyhow::Result<Vec<(u64, Bytes)>> {
        use futures::TryStreamExt;
        use object_store::ObjectStoreExt;
        let mut found: Vec<(u64, Path)> = Vec::new();
        let listed: Vec<ObjectMeta> = store.list(Some(&Path::from(snapshot::DIR))).try_collect().await?;
        for m in listed {
            if let Some(mark) = m.location.filename().and_then(|f| f.split('-').nth(2)?.parse().ok()) {
                found.push((mark, m.location));
            }
        }
        found.sort_unstable();
        let mut out = Vec::new();
        for (mark, at) in found {
            out.push((mark, store.get(&at).await?.bytes().await?));
        }
        Ok(out)
    }

    /// The catalog at log file `mark` as a snapshot must hold it: the log's files 1..=mark laid over nothing.
    async fn log_at(store: &Store, mark: u64) -> anyhow::Result<BTreeMap<Vec<u8>, Bytes>> {
        let files = read_files(store, (1..=mark).collect()).await?;
        let changes = changes_in(&files).await?.expect("no merge in the log");
        let mut state = Snapshot::new(BTreeMap::new());
        state.lay(changes).expect("text keys");
        Ok(state.into_all())
    }

    /// Snapshots taken while commits go on without a pause, some of them after the turn in files the snapshot's flush writes, each hold
    /// the catalog at their own mark (the log's files 1..=mark laid over nothing) and say its commit, and what the store holds at the
    /// end is the whole catalog. Two more after the load leave the newest two.
    #[tokio::test]
    async fn a_snapshot_taken_under_load_is_the_catalog_at_its_mark() -> anyhow::Result<()> {
        let store = slow_log(Duration::from_millis(30), 0);
        let w = Arc::new(Writer::open(store.clone(), "memory://t", None, false, crate::node_state::NodeState::unhosted()).await?);
        let turn = Arc::new(tokio::sync::Mutex::new(0u64)); // (the commit turn: a commit, and a snapshot's start, hold it)
        let over = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let writers: Vec<_> = (0..3u64)
            .map(|t| {
                let (w, turn, over) = (w.clone(), turn.clone(), over.clone());
                tokio::spawn(async move {
                    let mut i = 0;
                    while !over.load(Relaxed) {
                        let mut n = turn.lock().await;
                        *n += 1;
                        let key = format!("k{}", (i + t) % 4);
                        let mut puts = vec![("c".to_string(), Bytes::from(n.to_string()))];
                        let mut deletes = vec![];
                        match i % 5 {
                            4 => deletes.push(key),
                            _ => puts.push((key, Bytes::from(format!("{t}-{i}")))),
                        }
                        w.write(&puts, &deletes).await?;
                        w.hurry(); // (as a leader's every commit does)
                        drop(n);
                        i += 1;
                        tokio::time::sleep(Duration::from_millis(2)).await;
                    }
                    anyhow::Ok(())
                })
            })
            .collect();
        let mut between = 0;
        for _ in 0..10 {
            tokio::time::sleep(Duration::from_millis(40)).await;
            let (done, at_turn) = {
                let n = turn.lock().await;
                (w.snapshot(*n, 1).await?, w.wal.put.last())
            };
            let held = done.expect("a snapshot: the log has files").await?;
            let (mark, bytes) = snapshots_by_mark(&store).await?.pop().expect("the one just written");
            let log = log_at(&store, mark).await?;
            assert_eq!(held, commit_of(log.get(&b"c"[..]).cloned())?, "the commit it says is the one it holds");
            assert_eq!(snapshot::decode(&bytes).expect("reads back"), log, "the snapshot at mark {mark} (commit {held})");
            assert!(mark <= at_turn + 4, "the snapshot of file {at_turn} waited until {mark}, behind flushes the commits asked for");
            between += usize::from(mark > at_turn);
        }
        over.store(true, Relaxed);
        for h in writers {
            h.await??;
        }
        assert!(between >= 8, "{between} of 10 with a log file between the turn and the mark");
        for _ in 0..2 {
            w.write(&[("end".to_string(), Bytes::from_static(b"1"))], &[]).await?.durable().await?;
            let c = *turn.lock().await;
            w.snapshot(c, 1).await?.expect("a snapshot").await?;
        }
        assert_eq!(snapshots_by_mark(&store).await?.len(), 2, "the newest two are kept");
        let (all, read) = (b"".to_vec()..vec![0xff], snapshot::opened(&store, false, None).await?.expect("the newest, and the log after it"));
        assert_eq!(read.scan_whole(all.clone()).await?, w.scan_whole(all).await?, "the whole catalog at the end");
        Ok(())
    }

    /// A leader that was replaced while its snapshot was on its way: the next leader's snapshot stays the newest, the late one
    /// never takes its place (its mark is before the next one's fence), and goes with the next leader's second. One with a commit
    /// of its own not yet in the log writes none at all.
    #[tokio::test]
    async fn a_replaced_leaders_late_snapshot_is_never_the_newest() -> anyhow::Result<()> {
        let one = |k: &str, v: u64| vec![(k.to_string(), Bytes::from(v.to_string()))];
        for unwritten in [false, true] {
            let store = slow_log(Duration::ZERO, 0);
            let first = Writer::open(store.clone(), "memory://t", None, false, crate::node_state::NodeState::unhosted()).await?;
            first.write(&one("c", 1), &[]).await?.durable().await?;
            if unwritten {
                first.write(&one("c", 9), &[]).await?;
            }
            let late = first.snapshot(1, 1).await?.expect("a snapshot");
            let second = Writer::open(store.clone(), "memory://t", None, false, crate::node_state::NodeState::unhosted()).await?;
            second.write(&one("c", 2), &[]).await?.durable().await?;
            second.snapshot(2, 2).await?.expect("a snapshot").await?;
            let newest = snapshots_by_mark(&store).await?.pop().expect("the second's").0;
            assert_eq!(late.await.is_err(), unwritten, "a commit that isn't in the log is in no snapshot");
            assert_eq!(snapshots_by_mark(&store).await?.pop().map(|(mark, _)| mark), Some(newest), "the second leader's is the newest still");
            let read = snapshot::opened(&store, false, None).await?.expect("the second's");
            assert_eq!(read.get("c", false).await?, Some(Bytes::from_static(b"2")));
            second.write(&one("c", 3), &[]).await?.durable().await?;
            second.snapshot(3, 2).await?.expect("a snapshot").await?;
            assert_eq!(snapshots_by_mark(&store).await?.first().map(|(mark, _)| *mark), Some(newest), "the late one is let go of first");
        }
        Ok(())
    }

    /// A log file whose put lands but answers with an error is no reason for a snapshot to name a mark before it: every snapshot
    /// written holds the log at its own mark, exactly, or none is written (the writer may be shut out by the lost answer: that's
    /// its own error).
    #[tokio::test]
    async fn a_log_put_that_lands_but_answers_with_an_error_is_no_snapshot_before_it() -> anyhow::Result<()> {
        let store = slow_log(Duration::ZERO, 3);
        let w = Writer::open(store.clone(), "memory://t", None, false, crate::node_state::NodeState::unhosted()).await?;
        for i in 0..6u64 {
            let key = format!("k{}", i % 3);
            let wrote = async { w.write(&[(key, Bytes::from(format!("{i}")))], &[]).await?.durable().await }.await;
            let _ = wrote; // (a write refused by the lost answer may be refused; the snapshots below are what is checked)
            if let Ok(Some(done)) = w.snapshot(i + 1, 1).await {
                let _ = done.await;
            }
            for (mark, bytes) in snapshots_by_mark(&store).await? {
                assert_eq!(snapshot::decode(&bytes).expect("reads back"), log_at(&store, mark).await?, "a snapshot at mark {mark} is the log at its mark");
            }
        }
        Ok(())
    }

    /// A writer that opens a lake alone and snapshots ends the log with a commit: the snapshot's mark is the log's last file, that file
    /// is not empty (the commit's own record, written again), and a view of the lake reads the lake's state from it. A second snapshot
    /// adds no file to the log.
    #[tokio::test]
    async fn a_snapshot_after_an_open_alone_ends_the_log_with_a_commit() -> anyhow::Result<()> {
        let store: Store = Arc::new(InMemory::new());
        let first = Writer::open(store.clone(), "memory://t", None, false, crate::node_state::NodeState::unhosted()).await?;
        first.write(&[("c".to_string(), Bytes::from_static(b"1")), ("a".to_string(), Bytes::from_static(b"x"))], &[]).await?.durable().await?;
        first.write(&[("c".to_string(), Bytes::from_static(b"2")), ("b".to_string(), Bytes::from_static(b"y"))], &[]).await?.durable().await?;
        first.close().await?;
        let second = Writer::open(store.clone(), "memory://t", None, false, crate::node_state::NodeState::unhosted()).await?;
        let all = b"".to_vec()..vec![0xff];
        let want = second.scan_whole(all.clone()).await?;
        second.snapshot(2, 1).await?.expect("a snapshot").await?;
        let files = wal_files(&store).await?;
        let (last, size) = *files.last().expect("a log");
        assert!(size > 0, "the log's last file is not the store's empty fence: {files:?}");
        let (mark, _) = snapshots_by_mark(&store).await?.pop().expect("the snapshot");
        assert_eq!(mark, last, "the snapshot's mark is the log's last file");
        let view = crate::kv::view(&store).await.expect("a view of the lake, from its log");
        let read = view.open(store.clone(), "memory://t".to_string(), None, false, crate::node_state::NodeState::unhosted()).await?;
        assert_eq!(read.scan_whole(all.clone()).await?, want, "the lake's state");
        second.snapshot(2, 1).await?.expect("a snapshot, nothing new").await?;
        assert_eq!(wal_files(&store).await?, files, "a second snapshot adds no file to the log");
        second.close().await?;
        Ok(())
    }

    /// `size` bytes that don't compress, others for each `seed`.
    pub(super) fn noise(seed: u64, size: usize) -> Bytes {
        let mut x = seed + 1;
        (0..size).map(|_| { x ^= x << 13; x ^= x >> 7; x ^= x << 17; x as u8 }).collect()
    }

    /// A log of `files` commits of `size` bytes each, none of them folded into the store: written by a writer that is left open, as
    /// one that crashed. The next open of the lake fences that writer out and replays the log. Its model.
    async fn unfolded_log(store: &Store, files: u64, size: usize) -> anyhow::Result<BTreeMap<String, Bytes>> {
        let w = Writer::open(store.clone(), "memory://t", None, false, crate::node_state::NodeState::unhosted()).await?;
        let mut want = BTreeMap::new();
        for i in 0..files {
            let (key, value) = (format!("k{i:03}"), noise(i, size));
            let written = w.write(&[(key.clone(), value.clone())], &[]).await?;
            w.hurry();
            written.durable().await?;
            want.insert(key, value);
        }
        std::mem::forget(w);
        Ok(want)
    }

    /// A whole open reads its log ahead of the replay (`WholeWal::opening`): over a store that takes 20 ms a log GET, a writer or a
    /// reader opened over a log of 100 files, none folded, has more than 8 log GETs in flight at once, makes at most 100 + 16 of them
    /// in all, and holds the model. Then again with files of 100 KB each: 10 MB in all.
    #[tokio::test]
    async fn a_whole_open_reads_its_log_ahead() -> anyhow::Result<()> {
        let all = b"".to_vec()..vec![0xff];
        for size in [16usize, 100 << 10] {
            for reader in [false, true] {
                let wal = counted_log(Duration::ZERO, 0, Duration::from_millis(20));
                let store: Store = wal.clone();
                let want = unfolded_log(&store, 100, size).await?;
                wal.gets.store(0, Relaxed);
                wal.most.store(0, Relaxed);
                let (got, gets, most) = match reader {
                    true => {
                        let r = Reader::open(store.clone(), false, None, Duration::from_secs(1)).await?;
                        let (gets, most) = (wal.gets.load(Relaxed), wal.most.load(Relaxed));
                        let got = r.scan_whole(all.clone()).await?;
                        r.close().await?;
                        (got, gets, most)
                    }
                    false => {
                        let w = Writer::open(store.clone(), "memory://t", None, false, crate::node_state::NodeState::unhosted()).await?;
                        let (gets, most) = (wal.gets.load(Relaxed), wal.most.load(Relaxed));
                        let got = w.scan_whole(all.clone()).await?;
                        w.close().await?;
                        (got, gets, most)
                    }
                };
                let who = format!("size {size}, reader {reader}");
                assert_eq!(got, want, "{who}: the model");
                assert!(most > 8, "{who}: {most} log GETs in flight at once");
                assert!(gets <= 100 + 16, "{who}: {gets} log GETs in all");
            }
        }
        Ok(())
    }
}
