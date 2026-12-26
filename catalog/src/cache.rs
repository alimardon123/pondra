//! Two caches in front of the bucket. Lake objects are never overwritten (every write creates a
//! new object), so nothing cached can go stale: no invalidation, ever.
//!
//! * `Disk`, the local SSD tier: whole objects (Parquet files, log segments) on this node's disk.
//!   Filled three ways — a node keeps what it writes, fetches whole what it reads, or keeps the read's own bytes
//!   when they are the whole file (a statement at most a quarter of it, `CachedStore::admit`: a big scan reads through), and
//!   prefetches what every commit brings in (see `Lake::prefetch`) — so recent data is read from local disk
//!   on every node, not from the bucket. The bucket stays the only durable copy.
//! * `CachedStore`, what DataFusion reads through: byte ranges in memory, then the SSD tier, then
//!   the bucket. It also serves DataFusion's object-store interface (object_store 0.13) from our
//!   single S3 client (0.14), so the binary carries one HTTP/TLS stack.
//! * Files outside the lakes (ADR-026) can change under their names, so their byte ranges are
//!   kept only as a version (`Outside`): the e-tag and size the statement's own listing saw.
use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::{self, BoxStream, StreamExt, TryStreamExt};
use object_store_df::path::Path;
use object_store_df::{
    CopyOptions, Error, GetOptions, GetRange, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};
use crate::bridge::Bridge;
use crate::ledger::{ByteLru, Charged};
use std::collections::HashSet;
use std::ops::Range;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

/// The SSD tier's size limit (`Disk::resize`): what it holds, plus the disk's free room, less a fifth of the disk (`total`)
/// kept free for spills and the lake's own upkeep, so the tier never takes the disk past 80% full; `cap` (PONDRA_CACHE_GB)
/// caps it. Never below 0.
pub(crate) fn tier_most(cap: Option<u64>, held: u64, free: u64, total: u64) -> u64 {
    let most = held.saturating_add(free).saturating_sub(total / 5);
    cap.map_or(most, |cap| most.min(cap))
}

/// The tier's cap when PONDRA_CACHE_GB is not set, as `Disk::open` takes it. A program's own process (`hosted`), or a node
/// with no PONDRA_CACHE_DIR (a notebook's sandbox may have a few GB), keeps a quarter of the disk's free room, 20 GB at most
/// (20 GB where the room can't be read). A server with its own folder takes the room up to 80% (`tier_most`): no cap.
pub(crate) fn default_tier_cap(space: Option<(u64, u64)>, hosted: bool, dir_set: bool) -> Option<u64> {
    if dir_set && !hosted {
        return None;
    }
    Some(space.map_or(20 << 30, |(free, _)| (free / 4).min(20 << 30)))
}

/// How long a fetch's temporary file must be untouched before an open of the tier deletes it. A node beside may still be
/// writing its own (a handover, `node/run.rs`): deleting one then would make its rename after the fetch fail. A crashed
/// fetch's file lives until an open this long after.
const STALE_TMP: std::time::Duration = std::time::Duration::from_secs(10 * 60);

/// The local SSD tier: whole lake objects under `dir`, at their lake paths, least recently used
/// evicted past its limit (`resize`).
pub struct Disk {
    pub dir: PathBuf,
    cap: Option<u64>,                                // PONDRA_CACHE_GB: a cap on the limit (None: the disk's room alone)
    most: AtomicU64,                                 // the limit now, in bytes
    index: Mutex<ByteLru<String, u64>>,              // lake path -> bytes
    store: Arc<dyn object_store::ObjectStore>,       // the lake (for background fetches)
    busy: Mutex<HashSet<String>>,                     // fetches in flight
    slots: Arc<tokio::sync::Semaphore>,
    node: Arc<crate::node_state::NodeState>,          // whose fetches they are: its stop ends them
}

/// The tier's file that says which start of the machine wrote its newest files (`Machine::boot`).
const BOOT: &str = ".boot";

/// How long before the newest file one was surely on the disk itself: the system writes a file's bytes out within about 35 s.
const SETTLED: std::time::Duration = std::time::Duration::from_secs(120);

/// A whole file of this many bytes or less is written to the tier before its read returns (`Disk::keep_later`); a bigger one
/// is written in the background.
const WHOLE_PUT: usize = 1 << 20;

impl Disk {
    /// Open (and index) the tier; what an earlier run left there is still good. But a machine that lost its power may have
    /// kept a file's name and not all its bytes (none is synced: the bucket has them all): at the first open after another
    /// start, the files of the last `SETTLED` before it are let go, and an empty one always is. Its limit is the disk's room (`tier_most`),
    /// or `cap` (or 20 GB) where the disk's space can't be read.
    pub fn open(dir: PathBuf, cap: Option<u64>, store: Arc<dyn object_store::ObjectStore>, node: Arc<crate::node_state::NodeState>) -> std::io::Result<Arc<Disk>> { Self::open_in(dir, cap, store, node, crate::machine::process().boot()) }

    /// `open`, in this start of the machine.
    fn open_in(dir: PathBuf, cap: Option<u64>, store: Arc<dyn object_store::ObjectStore>, node: Arc<crate::node_state::NodeState>, boot: Option<String>) -> std::io::Result<Arc<Disk>> {
        std::fs::create_dir_all(&dir)?;
        let boot = boot.filter(|b| !std::fs::read_to_string(dir.join(BOOT)).is_ok_and(|was| same_start(&was, b)));
        let mut found = vec![];
        let mut todo = vec![dir.clone()];
        while let Some(d) = todo.pop() {
            for e in std::fs::read_dir(d)?.flatten() {
                let (path, meta) = (e.path(), e.metadata()?);
                match meta.is_dir() {
                    true => todo.push(path),
                    // A temporary file is never indexed: only a stale one goes, and a fresh one is skipped, not indexed.
                    false if path.extension().is_some_and(|x| x == "tmp") => {
                        if meta.modified().ok().and_then(|t| t.elapsed().ok()).is_some_and(|a| a >= STALE_TMP) {
                            drop(std::fs::remove_file(path));
                        }
                    }
                    false if path == dir.join(BOOT) => {}
                    false => found.push((meta.modified()?, path.strip_prefix(&dir).unwrap().to_string_lossy().replace('\\', "/"), meta.len())),
                }
            }
        }
        found.sort(); // oldest first, so they are evicted first
        let sure = found.last().filter(|_| boot.is_some()).and_then(|(newest, ..)| newest.checked_sub(SETTLED));
        found.retain(|(at, key, len)| {
            let kept = *len > 0 && sure.is_none_or(|sure| *at <= sure);
            if !kept {
                drop(std::fs::remove_file(dir.join(key)));
            }
            kept
        });
        if let Some(boot) = boot {
            drop(std::fs::write(dir.join(BOOT), boot)); // (once they are gone: an open cut short does it again)
        }
        let index = Mutex::new(ByteLru::new(usize::MAX)); // (no limit until `resize` sets it, so no file found is let go early)
        let disk = Arc::new(Disk { dir, cap, most: AtomicU64::new(u64::MAX), index, store, busy: Default::default(), slots: Arc::new(tokio::sync::Semaphore::new(4)), node });
        found.into_iter().for_each(|(_, key, len)| disk.index_put(key, len));
        disk.resize(Some(cap.unwrap_or(20 << 30)));
        Ok(disk)
    }

    /// The tier's size limit now, in bytes (`resize`).
    pub fn limit(&self) -> u64 { self.most.load(Ordering::Relaxed) }

    /// Sizes the tier to the disk's room now (`tier_most`), and lets go of the least recently used past it. Where the disk's
    /// space can't be read, the limit becomes `fallback`; with none, it stays.
    fn resize(&self, fallback: Option<u64>) {
        let space = crate::machine::process().space(&self.dir);
        let mut ix = self.index.lock().unwrap(); // (under the lock, as `index_put`: a put of the same key waits for the delete)
        let most = match (space, fallback) {
            (Some((free, total)), _) => tier_most(self.cap, ix.bytes() as u64, free, total),
            (None, Some(most)) => most,
            (None, None) => return,
        };
        self.most.store(most, Ordering::Relaxed);
        let left = ix.set_most(usize::try_from(most).unwrap_or(usize::MAX));
        self.let_go(ix, left);
    }

    /// Re-sizes the tier every second, so spills and other files that take the disk's room give it back. The loop holds the
    /// tier weakly and ends when it is dropped.
    pub fn watch(self: &Arc<Self>) {
        let tier = Arc::downgrade(self);
        self.background(async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                let Some(disk) = tier.upgrade() else { break };
                disk.resize(None);
            }
        });
    }

    /// The tier's own work in the background (its fetches, its re-sizing), as its node's: the node's stop ends it.
    fn background(&self, work: impl std::future::Future<Output = ()> + Send + 'static) {
        self.node.tasks.spawn_node(crate::spawns::Vital::Stop, work);
    }

    /// Where `key` is on disk, and its size — if it's here.
    pub fn get(&self, key: &str) -> Option<(PathBuf, u64)> {
        let len = *self.index.lock().unwrap().get(key)?;
        Some((self.dir.join(key), len))
    }

    /// Takes `key` out of the index alone: its file is gone already (another node sharing the folder let it go).
    pub fn forget(&self, key: &str) { self.index.lock().unwrap().pop(key); }

    /// Keep an object (written atomically: a reader never sees half a file; the temporary name
    /// is unique, as two writers — or two nodes sharing the folder — may keep the same object).
    pub fn put(&self, key: &str, bytes: &[u8]) {
        let (path, tmp) = (self.dir.join(key), self.dir.join(format!("{key}.{}.tmp", uuid::Uuid::new_v4().simple())));
        let ok = path.parent().map_or(Ok(()), std::fs::create_dir_all).and_then(|_| std::fs::write(&tmp, bytes)).and_then(|_| std::fs::rename(&tmp, &path));
        if ok.is_ok() {
            self.index_put(key.to_string(), bytes.len() as u64);
        }
    }

    /// A file of the tier written as its bytes come (`store::Sending`): into a temporary file, put in place and counted by
    /// `DiskWrite::done`. None: the temporary file can't be made (the object is the bucket's alone, as after a `put` that fails).
    pub fn writer(self: &Arc<Self>, key: &str) -> Option<DiskWrite> {
        let tmp = self.dir.join(format!("{key}.{}.tmp", uuid::Uuid::new_v4().simple()));
        tmp.parent().map_or(Ok(()), std::fs::create_dir_all).ok()?;
        let file = std::fs::File::create(&tmp).ok()?;
        Some(DiskWrite { disk: self.clone(), key: key.into(), tmp, file: Some(file), len: 0 })
    }

    fn index_put(&self, key: String, len: u64) {
        // What leaves goes: the least recently used past the tier's size, or this file itself when it alone is past it (the
        // rest of the tier stays).
        let mut ix = self.index.lock().unwrap();
        let left = ix.put(key, len, usize::try_from(len).unwrap_or(usize::MAX));
        self.let_go(ix, left);
    }

    /// Takes evicted files out of the tier. Under the lock each is renamed to a temporary name, so the index no longer has it
    /// and a re-fetch's `put` of the same key is not deleted by the removal; the removal runs once the lock is let go. A
    /// temporary file a crash leaves is swept by `open`.
    fn let_go(&self, ix: MutexGuard<'_, ByteLru<String, u64>>, evicted: Vec<(String, u64)>) {
        let renamed: Vec<PathBuf> = evicted
            .into_iter()
            .filter_map(|(old, _)| {
                let tmp = self.dir.join(format!("{old}.{}.tmp", uuid::Uuid::new_v4().simple()));
                std::fs::rename(self.dir.join(&old), &tmp).ok().map(|_| tmp)
            })
            .collect();
        drop(ix);
        renamed.iter().for_each(|tmp| {
            std::fs::remove_file(tmp).ok();
        });
    }

    /// Fetch a whole object into the tier in the background (at most 4 at a time), unless it is already here or on its way.
    /// True when it started a fetch (not there, not on its way, and the tier has room for something).
    pub fn fetch_later(self: &Arc<Self>, key: String) -> bool {
        if self.limit() == 0 || self.get(&key).is_some() || self.busy.lock().unwrap().contains(&key) {
            return false;
        }
        let disk = self.clone();
        self.background(async move {
            disk.fetch_now(key).await;
        });
        true
    }

    /// Keep `bytes` as the whole object `key`, with no request: a whole file a read has (`CachedStore::admit`). Up to
    /// `WHOLE_PUT` bytes it is written here and now, so a program that ends right after its answer has kept it; a bigger one
    /// in the background. True when it started to keep it; false when it is there, or on its way (as `fetch_later`).
    pub fn keep_later(self: &Arc<Self>, key: String, bytes: Bytes) -> bool {
        if !self.claim(&key) {
            return false;
        }
        match bytes.len() <= WHOLE_PUT {
            true => self.put_claimed(&key, &bytes),
            false => {
                let disk = self.clone();
                self.background(async move { disk.put_claimed(&key, &bytes) });
            }
        }
        true
    }

    /// Claims `key` for the one that fetches or keeps it now; false when it is there, or on its way. Claimed first and looked for
    /// after: one that was on its way until a moment ago is there by then, and isn't fetched twice.
    fn claim(&self, key: &str) -> bool {
        if !self.busy.lock().unwrap().insert(key.into()) {
            return false;
        }
        let there = self.get(key).is_some();
        if there {
            self.busy.lock().unwrap().remove(key);
        }
        !there
    }

    /// `put` of a key that `keep_later` has claimed: the claim is let go of once the bytes are written.
    fn put_claimed(&self, key: &str, bytes: &[u8]) {
        self.put(key, bytes);
        self.busy.lock().unwrap().remove(key);
    }

    /// Fetch a whole object into the tier, one slot of the 4 while it comes, unless it is already here or on its way; the
    /// bytes fetched (none where it was there already). Both the background fetches and the warm-up use it.
    pub async fn fetch_now(&self, key: String) -> u64 {
        if !self.claim(&key) {
            return 0;
        }
        let _slot = self.slots.clone().acquire_owned().await;
        let path = object_store::path::Path::from(key.as_str());
        let mut fetched = 0;
        if let Ok(r) = self.store.get_opts(&path, Default::default()).await {
            if let Ok(bytes) = r.bytes().await {
                fetched = bytes.len() as u64;
                self.put(&key, &bytes);
            }
        }
        self.busy.lock().unwrap().remove(&key);
        fetched
    }

    /// A byte range of a cached object. One past its end is `UnexpectedEof`.
    pub async fn read(&self, path: PathBuf, range: Range<u64>) -> std::io::Result<Bytes> {
        use tokio::io::{AsyncReadExt, AsyncSeekExt};
        if range.start > range.end {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        let mut f = tokio::fs::File::open(path).await?;
        f.seek(std::io::SeekFrom::Start(range.start)).await?;
        let mut buf = vec![0; (range.end - range.start) as usize];
        f.read_exact(&mut buf).await?;
        Ok(buf.into())
    }
}

type Entry = (Bytes, ObjectMeta, Range<u64>);

/// What a kept range is charged: its bytes, and beside them its key, its object's names and version, and its place in the
/// cache, each as the allocator gives it (`given`). (A HEAD's entry holds those alone; a small file's footer about as many
/// of them as bytes.)
fn charge(key: &str, (bytes, meta, _): &Entry) -> usize {
    const PLACE: usize = std::mem::size_of::<(String, (Entry, usize))>() + 48; // (the LRU's node, its links and its slot in the table)
    let said = |s: &Option<String>| s.as_ref().map_or(0, |s| given(s.len()));
    given(bytes.len()) + given(key.len()) + given(meta.location.as_ref().len()) + said(&meta.e_tag) + said(&meta.version) + PLACE
}

/// The bytes an allocation of `n` takes: jemalloc gives one of four sizes a doubling, so a cache of ranges, each of its own
/// odd length, held about 8% more than their lengths (12-21, a soak's nodes by jemalloc's heap profile).
fn given(n: usize) -> usize {
    match n {
        0 => 0,
        1..=128 => n.next_multiple_of(16),
        _ => n.next_multiple_of(n.next_power_of_two() / 8),
    }
}

/// A body of `range`'s bytes, in an allocation of its own: what a cache keeps holds what it is charged. A client's `bytes()`
/// gives a body that came in one piece as it came, a slice of its connection's read buffer, and the buffer stays whole for as
/// long as the slice does: kept 2 KB ranges held 4 times that, and 5 KB ones 48 times on a connection that had read 1 MB ones.
async fn own<E>(range: &Range<u64>, body: impl futures::Stream<Item = Result<Bytes, E>>) -> Result<Bytes, E> {
    let room = bytes::BytesMut::with_capacity((range.end - range.start) as usize);
    let whole = body.try_fold(room, |mut whole, piece| async move {
        whole.extend_from_slice(&piece);
        Ok(whole)
    });
    Ok(whole.await?.freeze())
}

/// Byte ranges of objects outside the lakes, in memory, shared by every store
/// (`PONDRA_FILES_CACHE_MB`, 512): each kept under the version its statement listed — the e-tag
/// (or the time) and size a listing or HEAD gave just before — and fetched as that version
/// (`if_match`), so a newer version's bytes are never kept under an older one's key. The next
/// statement lists again, and a file changed since is a new key.
struct Outside {
    seen: lru::LruCache<String, (String, Option<String>)>, // store|location -> (version, e-tag)
    ranges: ByteLru<String, Entry>,                          // store|location|version|range -> bytes
}

static OUTSIDE: std::sync::LazyLock<Arc<OutsideCell>> = std::sync::LazyLock::new(|| {
    let seen = lru::LruCache::new(std::num::NonZeroUsize::new(100_000).expect("nonzero"));
    Arc::new(OutsideCell(Mutex::new(Outside { seen, ranges: ByteLru::new(files_cache_bytes()) })))
});

/// The ranges of files outside the lakes, as the node's line counts them (`cache_bytes{cache="files"}`, 11-07 audit M4).
pub fn outside() -> Arc<dyn Charged> { OUTSIDE.clone() }

/// `Outside` under its `Mutex`, newtyped so the line's charge (base's `Charged`) can be implemented for it: the orphan rule.
struct OutsideCell(Mutex<Outside>);

impl std::ops::Deref for OutsideCell {
    type Target = Mutex<Outside>;
    fn deref(&self) -> &Self::Target { &self.0 }
}

impl Charged for OutsideCell {
    fn held(&self) -> usize { self.lock().unwrap_or_else(std::sync::PoisonError::into_inner).ranges.bytes() }

    fn give_back(&self, bytes: usize) -> usize { crate::ledger::give_back_from(&self.0, |o| &mut o.ranges, bytes) }

    fn gives_back(&self) -> bool { true }

    /// Inside the whole line, unless `PONDRA_FILES_CACHE_MB` gives them a budget of their own.
    fn inside(&self) -> bool { crate::env::get("PONDRA_FILES_CACHE_MB").is_none() }
}

fn files_cache_bytes() -> usize { crate::env::value::<usize>("PONDRA_FILES_CACHE_MB") << 20 }

/// Keeps a range (or a block) of a file outside the lakes, the least recently used going past `files_cache_bytes`.
fn keep_outside(key: String, entry: Entry) {
    let bytes = charge(&key, &entry);
    let mut o = OUTSIDE.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let mut left = o.ranges.set_most(files_cache_bytes());
    left.extend(o.ranges.put(key, entry, bytes));
    drop(o); // (what left is let go of outside the lock)
}

#[derive(Debug)]
pub struct CachedStore {
    inner: Arc<dyn object_store::ObjectStore>,
    bridge: fn(Arc<dyn object_store::ObjectStore>) -> Bridge, // (as a lake's bucket, or as a place outside)
    cache: Mutex<ByteLru<String, Entry>>, // objects' ranges, at most `max_bytes` of them
    tiers: std::sync::RwLock<Vec<(String, Arc<Disk>)>>, // each lake's SSD tier, by its prefix as `lakes` keeps it: its own, and a base's (`add_lake`)
    lakes: std::sync::RwLock<Vec<String>>, // the prefix of each lake read through it (`a/b/`, or `` at the bucket's root)
    id: String, // (this store, in the keys of `OUTSIDE`)
    blocks: Arc<tokio::sync::Semaphore>, // the blocks (and pieces) in flight from it at once (`side_by_side`)
    flights: Mutex<std::collections::HashMap<String, Arc<tokio::sync::OnceCell<Entry>>>>, // a lake file's ranges being fetched, by key (`in_flight`)
    seen: Mutex<ByteLru<String, usize>>, // files a statement read through without keeping (part of no statement's share): the next read by another statement keeps it (lks1204/L1), by tier key, the statement's `Requests::id`
}

/// A file outside the lakes is read in blocks of this size (`in_blocks`), and a longer range of a lake's file not on this
/// node's disk yet in pieces of it (`in_pieces`): one connection to a bucket carries some tens of MB a second, so a few MB
/// of column chunks fetched as one range waited on one connection. (TPC-H's first runs over Parquet files on R2 took 1.65x
/// DuckDB's, which fetches 2 MB pieces, up to 16 at once.)
const BLOCK: u64 = 2 << 20;
/// A range's blocks in flight at once, and a store's.
const BLOCKS_A_RANGE: usize = 16;
const BLOCKS_A_STORE: usize = 64;
/// A statement fills at most a quarter of the SSD tier with files it reads for the first time (lks1204/L1).
const SHARE: u64 = 4;
/// The names of files a statement read through without keeping (`CachedStore::seen`): at most this many bytes of them,
/// about 40,000 names.
const SEEN_BYTES: usize = 4 << 20;

impl std::fmt::Debug for Disk {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "Disk({:?})", self.dir) }
}

/// The bucket's byte ranges held in memory, the least recently used given back first.
impl Charged for CachedStore {
    fn held(&self) -> usize { self.cache.held() }

    fn give_back(&self, bytes: usize) -> usize { self.cache.give_back(bytes) }

    fn gives_back(&self) -> bool { true }

    fn inside(&self) -> bool { !crate::store::own_cache_budget() }
}

impl CachedStore {
    pub fn new(inner: Arc<dyn object_store::ObjectStore>, max_bytes: usize, disk: Option<(Arc<Disk>, String)>, prefix: &str) -> Self {
        let id = uuid::Uuid::new_v4().simple().to_string();
        let this = Self { inner, bridge: Bridge::lakes, cache: Mutex::new(ByteLru::new(max_bytes)), tiers: Default::default(), lakes: Default::default(), id, blocks: Arc::new(tokio::sync::Semaphore::new(BLOCKS_A_STORE)), flights: Default::default(), seen: Mutex::new(ByteLru::new(SEEN_BYTES)) };
        this.add_lake(prefix, disk.map(|(d, _)| d)); // (the prefix in `disk` is the lake's own, as `prefix`)
        this
    }

    /// A store of files outside any lake (a bucket `CREATE SECRET` covers, a web server).
    pub fn files(inner: Arc<dyn object_store::ObjectStore>) -> Self {
        Self { inner, bridge: Bridge::outside, cache: Mutex::new(ByteLru::new(0)), tiers: Default::default(), lakes: Default::default(), id: uuid::Uuid::new_v4().simple().to_string(), blocks: Arc::new(tokio::sync::Semaphore::new(BLOCKS_A_STORE)), flights: Default::default(), seen: Mutex::new(ByteLru::new(SEEN_BYTES)) }
    }

    /// The bytes of objects' ranges held in memory now (at most `max_bytes`).
    fn saw(&self, m: &ObjectMeta) { saw(&self.id, &self.lakes.read().unwrap(), m) }

    /// An object outside the lakes: a byte range of the version last listed, from memory or
    /// fetched as that version; anything else (a whole object, a HEAD, one never listed) as it is.
    async fn outside_get(&self, location: &Path, mut options: GetOptions) -> Result<GetResult> {
        let bridge = (self.bridge)(self.inner.clone());
        let at = format!("{}|{location}", self.id);
        let seen = OUTSIDE.lock().unwrap_or_else(std::sync::PoisonError::into_inner).seen.get(&at).cloned();
        let (Some((listed, e_tag)), Some(range), false) = (seen, options.range.clone(), options.head) else {
            let r = bridge.get_opts(location, options).await?;
            self.saw(&r.meta);
            return Ok(r);
        };
        let key = format!("{at}|{listed}|{range:?}");
        if let Some(entry) = OUTSIDE.lock().unwrap_or_else(std::sync::PoisonError::into_inner).ranges.get(&key).cloned() {
            return Ok(result(entry));
        }
        options.if_match = e_tag; // (changed since it was listed: an error, not another version's bytes)
        if let GetRange::Bounded(r) = &range {
            if let Some(entry) = self.in_blocks(&bridge, location, &options, &at, &listed, r.clone()).await? {
                return Ok(result(entry));
            }
        }
        let r = bridge.get_opts(location, options).await?;
        let (meta, range) = (r.meta.clone(), r.range.clone());
        let entry = (own(&range, r.into_stream()).await?, meta, range);
        if version(&entry.1) == listed {
            // (a store without e-tags whose file changed meanwhile: read, not kept)
            keep_outside(key, entry.clone());
        }
        Ok(result(entry))
    }

    /// Range `r` of the version `listed` of a file outside the lakes, out of its blocks: the `BLOCK`s of the file, at
    /// multiples of `BLOCK`, each kept on its own (`Outside`), so a range a query reads finds the blocks an earlier
    /// query's ranges brought in, though DataFusion merged those otherwise (a query touching other columns of a file
    /// fetched again all it read). The blocks not here are fetched side by side (`BLOCKS_A_RANGE` at once, and
    /// `BLOCKS_A_STORE` from this store). None for a range under a quarter of a block that its blocks don't all hold:
    /// fetched as it is (a footer's few KB aren't worth a block).
    async fn in_blocks(&self, bridge: &Bridge, location: &Path, options: &GetOptions, at: &str, listed: &str, r: Range<u64>) -> Result<Option<Entry>> {
        let Some(size) = listed.rsplit_once(':').and_then(|(_, n)| n.parse::<u64>().ok()) else { return Ok(None) }; // (`version`)
        if r.start >= r.end || r.end > size {
            return Ok(None);
        }
        let (first, last) = (r.start / BLOCK, (r.end - 1) / BLOCK);
        let key = |i: u64| format!("{at}|{listed}|#{i}");
        let mut have: Vec<Option<Entry>> = {
            let mut o = OUTSIDE.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            (first..=last).map(|i| o.ranges.get(&key(i)).cloned()).collect()
        };
        let missing: Vec<u64> = (first..=last).zip(&have).filter(|(_, h)| h.is_none()).map(|(i, _)| i).collect();
        if !missing.is_empty() && r.end - r.start < BLOCK / 4 {
            return Ok(None);
        }
        let fetched = self.side_by_side(bridge, location, options, missing.iter().copied().map(|i| i * BLOCK..((i + 1) * BLOCK).min(size))).await?;
        for (i, e) in missing.iter().zip(&fetched) {
            if version(&e.1) == listed {
                keep_outside(key(*i), e.clone());
            }
        }
        let mut fetched = fetched.into_iter();
        have.iter_mut().filter(|h| h.is_none()).for_each(|h| *h = fetched.next());
        let blocks: Vec<Entry> = have.into_iter().flatten().collect();
        let meta = blocks[0].1.clone();
        if blocks.iter().any(|b| version(&b.1) != version(&meta)) {
            return Err(Error::Generic { store: "files", source: format!("{location} changed while it was read").into() });
        }
        let base = first * BLOCK;
        let bytes = match &blocks[..] {
            [one] => one.0.slice((r.start - base) as usize..((r.end - base) as usize).min(one.0.len())),
            _ => {
                let mut all = bytes::BytesMut::with_capacity((r.end - r.start) as usize);
                for (k, b) in blocks.iter().enumerate() {
                    let at = base + k as u64 * BLOCK;
                    let (from, to) = (r.start.max(at) - at, (r.end.min(at + b.0.len() as u64)).saturating_sub(at));
                    all.extend_from_slice(&b.0[from as usize..to.max(from) as usize]);
                }
                all.freeze()
            }
        };
        Ok(Some((bytes, meta, r)))
    }

    /// Range `whole` of a lake's file, fetched as pieces of a `BLOCK` side by side (`side_by_side`) and put together.
    async fn in_pieces(&self, location: &Path, whole: Range<u64>) -> Result<Entry> {
        let bridge = (self.bridge)(self.inner.clone());
        let pieces = (whole.start..whole.end).step_by(BLOCK as usize).map(|at| at..(at + BLOCK).min(whole.end));
        let got = self.side_by_side(&bridge, location, &GetOptions::default(), pieces).await?; // (a lake's file never changes)
        let mut all = bytes::BytesMut::with_capacity((whole.end - whole.start) as usize);
        got.iter().for_each(|(b, ..)| all.extend_from_slice(b));
        Ok((all.freeze(), got[0].1.clone(), whole))
    }

    /// `ranges` of a file, each with `options` (a version to match, if any), fetched side by side: `BLOCKS_A_RANGE` at
    /// once, and `BLOCKS_A_STORE` from this store; in `ranges`' order.
    async fn side_by_side(&self, bridge: &Bridge, location: &Path, options: &GetOptions, ranges: impl Iterator<Item = Range<u64>>) -> Result<Vec<Entry>> {
        stream::iter(ranges)
            .map(|r| {
                let mut o = options.clone();
                o.range = Some(GetRange::Bounded(r));
                async move {
                    let _turn = self.blocks.acquire().await.map_err(|e| Error::Generic { store: "bucket", source: Box::new(e) })?;
                    let got = bridge.get_opts(location, o).await?;
                    let (meta, range) = (got.meta.clone(), got.range.clone());
                    Ok::<_, Error>((own(&range, got.into_stream()).await?, meta, range))
                }
            })
            .buffered(BLOCKS_A_RANGE)
            .try_collect()
            .await
    }

    /// Another lake in this bucket (attached, or a branch's base): its files are cached too, on its own SSD tier when it has one.
    pub fn add_lake(&self, prefix: &str, tier: Option<Arc<Disk>>) {
        let p = prefix.trim_matches('/');
        let p = if p.is_empty() { String::new() } else { format!("{p}/") };
        if let Some(disk) = tier {
            self.tiers.write().unwrap().push((p.clone(), disk));
        }
        self.lakes.write().unwrap().push(p);
    }

    /// The SSD tier a lake file is kept on, and its key there (its path in its lake): the tier of the lake whose prefix
    /// it is under, the longest (a lake at the bucket's root is `` and under every other).
    fn tier_of(&self, location: &Path) -> Option<(Arc<Disk>, String)> {
        let loc: &str = location.as_ref();
        let tiers = self.tiers.read().unwrap();
        let (p, disk) = tiers.iter().filter(|(p, _)| loc.starts_with(p.as_str())).max_by_key(|(p, _)| p.len())?;
        Some((disk.clone(), loc[p.len()..].trim_start_matches('/').to_string()))
    }

    /// Is this object in a lake (`sub`: in that part of it)? A lake's files (`data/`) are written
    /// once and never change: cached as they are. Other objects in the bucket (files outside the
    /// lake, ADR-026) may change under their names: kept only by version (`Outside`), and written
    /// as COPY … TO asks.
    fn in_lake(&self, location: &Path, sub: &str) -> bool { inside(&self.lakes.read().unwrap(), location, sub) }

    /// Not a lake's object: DataFusion may write it (COPY … TO beside a lake, never into one).
    fn outside(&self, location: &Path) -> Result<Bridge> {
        match self.in_lake(location, "") {
            true => Err(Error::PermissionDenied { path: location.to_string(), source: "a lake's objects are written by Pondra alone".into() }),
            false => Ok((self.bridge)(self.inner.clone())),
        }
    }

    /// Serve from the SSD tier if the object is there.
    async fn on_disk(&self, location: &Path, options: &GetOptions) -> Option<Entry> {
        let (disk, key) = self.tier_of(location)?;
        let (file, size) = disk.get(&key)?;
        let range = asked(options, size);
        let bytes = match options.head {
            true => Bytes::new(),
            false => match disk.read(file, range.clone()).await {
                Ok(bytes) => bytes,
                Err(e) => {
                    if matches!(e.kind(), std::io::ErrorKind::NotFound | std::io::ErrorKind::UnexpectedEof) {
                        disk.forget(&key); // (another node on this machine let it go, or it is short: fetched again, not read through from here on)
                    }
                    return None;
                }
            },
        };
        let meta = ObjectMeta { location: location.clone(), last_modified: chrono::DateTime::UNIX_EPOCH, size, e_tag: None, version: None };
        Some((bytes, meta, range))
    }

    /// A file fetched for a read goes to the SSD tier whole, as the statement's share allows: a statement's fetches stay
    /// within a quarter of the tier (`SHARE`), past that the file is read through and remembered in `seen`, and the next
    /// read by ANOTHER statement keeps it, whatever that statement's share. Work with no statement (the node's own) fetches as before.
    /// A whole file the read has (`whole_file`) is kept from its bytes, with no request (`Disk::keep_later`). One that the whole
    /// tier has no room for (a full disk's tier has none) is left where it is: it was fetched after each read, and let go of.
    fn admit(&self, location: &Path, entry: &Entry, head: bool) {
        let Some((disk, key)) = self.tier_of(location) else { return };
        let size = entry.1.size;
        if size > disk.limit() {
            return;
        }
        let whole = whole_file(entry, head).then(|| entry.0.clone());
        // (the one place that fills the tier under a key: from the bytes read, or by a fetch)
        let fill = |k: String| match &whole {
            Some(bytes) => disk.keep_later(k, bytes.clone()),
            None => disk.fetch_later(k),
        };
        let Some(statement) = crate::requests::current() else {
            fill(key); // (the node's own work: as before)
            return;
        };
        let again = self.seen.lock().unwrap().peek(&key).is_some_and(|id| *id != statement.id()); // (another statement read it through)
        if again {
            self.seen.lock().unwrap().pop(&key); // (ByteLru::pop keeps its byte count right)
            fill(key);
        } else if statement.admit(size, disk.limit() / SHARE) {
            if !fill(key) {
                statement.give_back(size); // (there already, or on its way: not this statement's)
            }
        } else if disk.get(&key).is_none() {
            let bytes = key.len() + 8;
            drop(self.seen.lock().unwrap().put(key, statement.id(), bytes));
        }
    }

    fn keep(&self, key: String, entry: Entry) {
        let bytes = charge(&key, &entry);
        let left = self.cache.lock().unwrap().put(key, entry, bytes);
        drop(left); // (let go of outside the lock)
    }

    /// A miss of `key`, fetched once however many miss it at once: the first one fetches and keeps it in memory, and the
    /// others wait for it and take its bytes. (li1030/A1: with 4 TPC-H clients started cold on a bucket paced like R2, a
    /// quarter of the bytes fetched were a range already on its way; one client alone, 5%.) A fetch that fails is
    /// tried again by the next one waiting, as each tried its own before.
    async fn in_flight<F: std::future::Future<Output = Result<Entry>>>(&self, location: &Path, key: String, head: bool, fetch: impl FnOnce() -> F) -> Result<Entry> {
        let flight = self.flights.lock().unwrap().entry(key.clone()).or_default().clone();
        let got = flight
            .get_or_try_init(|| async {
                let entry = fetch().await?;
                // (a whole file is kept under its whole key, so each of its ranges is cut from it: `cut`)
                let kept = match whole_file(&entry, head) {
                    true => whole_key(location),
                    false => key.clone(),
                };
                self.keep(kept, entry.clone()); // (before the flight ends: a miss after it finds the bytes kept)
                Ok::<_, Error>(entry)
            })
            .await
            .cloned();
        let mut flights = self.flights.lock().unwrap();
        if flights.get(&key).is_some_and(|f| Arc::ptr_eq(f, &flight)) {
            flights.remove(&key);
        }
        got
    }

    async fn fetch(&self, location: &Path, range: Option<GetRange>, head: bool) -> Result<Entry> {
        if let (Some(GetRange::Bounded(r)), false) = (&range, head) {
            if r.end - r.start > BLOCK {
                return self.in_pieces(location, r.clone()).await;
            }
        }
        let range = range.map(|r| match r {
            GetRange::Bounded(r) => object_store::GetRange::Bounded(r),
            GetRange::Offset(o) => object_store::GetRange::Offset(o),
            GetRange::Suffix(n) => object_store::GetRange::Suffix(n),
        });
        let opts = object_store::GetOptions { range, head, ..Default::default() };
        let res = self.inner.get_opts(&object_store::path::Path::parse(location.as_ref()).map_err(|e| generic(e.into()))?, opts).await.map_err(generic)?;
        let m = &res.meta;
        let meta = ObjectMeta { location: location.clone(), last_modified: m.last_modified, size: m.size, e_tag: m.e_tag.clone(), version: m.version.clone() };
        let range = res.range.clone();
        let bytes = if head { Bytes::new() } else { own(&range, res.into_stream()).await.map_err(generic)? };
        Ok((bytes, meta, range))
    }
}

fn result((bytes, meta, range): Entry) -> GetResult {
    let payload = GetResultPayload::Stream(stream::once(async move { Ok(bytes) }).boxed());
    GetResult { payload, meta, range, attributes: Default::default() }
}

/// The key of a lake file's read in the memory cache: its location, its range and whether it is a HEAD. Every key of the
/// cache is made here, the whole GET's (`whole_key`) too.
fn cache_key(location: &Path, range: &Option<GetRange>, head: bool) -> String { format!("{location}|{range:?}|{head}") }

/// The key of a whole GET of a lake file: a whole file is kept under it, and every range of it is cut from that entry.
fn whole_key(location: &Path) -> String { cache_key(location, &None, false) }

/// The range of a file of `size` bytes that `options` asks for, cut to the file's end. The SSD tier and the memory cut
/// answer a read with it.
fn asked(options: &GetOptions, size: u64) -> Range<u64> {
    match &options.range {
        Some(GetRange::Bounded(r)) => r.start..r.end.min(size),
        Some(GetRange::Offset(o)) => *o..size,
        Some(GetRange::Suffix(n)) => size.saturating_sub(*n)..size,
        None => 0..size,
    }
}

/// The answer to a read that the whole file's entry `whole` covers, as `options` asks for it (`asked`), its bytes cut from the
/// entry's. None where the bucket must answer: an empty or reversed range (`Bytes::slice` would panic on it). A HEAD gets the
/// entry's meta, with no bytes and the whole range.
fn cut(whole: &Entry, options: &GetOptions) -> Option<Entry> {
    let size = whole.1.size;
    if options.head {
        return Some((Bytes::new(), whole.1.clone(), 0..size));
    }
    let range = asked(options, size);
    match range.start < range.end && range.end <= whole.0.len() as u64 {
        true => Some((whole.0.slice(range.start as usize..range.end as usize), whole.1.clone(), range)),
        false => None,
    }
}

/// Is `entry` a whole file: its range is all of the file, and its bytes are all of it. A HEAD's entry has no bytes, so it is not.
fn whole_file(entry: &Entry, head: bool) -> bool {
    !head && entry.2.start == 0 && entry.2.end == entry.1.size && entry.0.len() as u64 == entry.1.size
}

/// May this object of a lake's `data/` be written again under its name? A published table's Delta log and Iceberg's numbered
/// metadata start over at 0 when it is published again, or dropped and brought back, and Iceberg's hint always is. Every other
/// name there is one file's for good. Nothing keeps these by their names: each read is the bucket's.
pub fn renewed(path: &str) -> bool {
    let name = path.rsplit('/').next().unwrap_or(path);
    let numbered = name.strip_prefix('v').and_then(|n| n.strip_suffix(".metadata.json")).is_some_and(|n| n.bytes().all(|b| b.is_ascii_digit()));
    path.contains("/_delta_log/") || numbered || name == "version-hint.text"
}

fn inside(lakes: &[String], location: &Path, sub: &str) -> bool { lakes.iter().any(|p| location.as_ref().starts_with(&format!("{p}{sub}"))) }

/// An object's version: its e-tag and size, or (a store without e-tags) its time, to the second as
/// every store's headers give it, and size.
fn version(m: &ObjectMeta) -> String {
    match &m.e_tag {
        Some(e) => format!("{e}:{}", m.size),
        None => format!("@{}:{}", m.last_modified.timestamp(), m.size),
    }
}

/// What a listing or HEAD says an object outside the lakes is now (`Outside`).
fn saw(id: &str, lakes: &[String], m: &ObjectMeta) {
    if !inside(lakes, &m.location, "") {
        OUTSIDE.lock().unwrap_or_else(std::sync::PoisonError::into_inner).seen.put(format!("{id}|{}", m.location), (version(m), m.e_tag.clone()));
    }
}

fn generic(e: object_store::Error) -> Error { Error::Generic { store: "lake", source: Box::new(e) } }

fn unsupported<T>() -> Result<T> { Err(Error::NotImplemented { operation: "write".into(), implementer: "pondra read cache".into() }) }

impl std::fmt::Display for CachedStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "CachedStore") }
}

#[async_trait]
impl ObjectStore for CachedStore {
    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        if !self.in_lake(location, "") {
            return self.outside_get(location, options).await;
        }
        if !self.in_lake(location, "data/") || renewed(location.as_ref()) {
            return (self.bridge)(self.inner.clone()).get_opts(location, options).await; // (the lake's other objects: its own client's)
        }
        let key = cache_key(location, &options.range, options.head);
        // (the exact key first; else the file's whole entry, if it is kept, cut to what is asked, both under one lock.
        // A repeated read of the whole file takes both lookups; its bytes are kept once, under the whole key.)
        let hit = {
            let mut cache = self.cache.lock().unwrap();
            cache.get(&key).cloned().or_else(|| cut(cache.get(&whole_key(location))?, &options))
        };
        let (from, entry) = match hit {
            Some(entry) => (crate::requests::From::Memory, entry),
            None => match self.on_disk(location, &options).await {
                Some(entry) => (crate::requests::From::Ssd, entry),
                None => {
                    let entry = self.in_flight(location, key, options.head, || self.fetch(location, options.range, options.head)).await?;
                    self.admit(location, &entry, options.head);
                    (crate::requests::From::Bucket, entry)
                }
            },
        };
        crate::requests::read_from(None, from, entry.0.len() as u64); // (the bytes of the file read, by where they came from)
        Ok(result(entry))
    }

    // DataFusion only reads the lake; Pondra writes through its own client. Beside it: COPY … TO.
    async fn put_opts(&self, at: &Path, data: PutPayload, o: PutOptions) -> Result<PutResult> { self.outside(at)?.put_opts(at, data, o).await }
    async fn put_multipart_opts(&self, at: &Path, o: PutMultipartOptions) -> Result<Box<dyn MultipartUpload>> { self.outside(at)?.put_multipart_opts(at, o).await }
    fn delete_stream(&self, at: BoxStream<'static, Result<Path>>) -> BoxStream<'static, Result<Path>> {
        let (inner, bridge, lakes) = (self.inner.clone(), self.bridge, self.lakes.read().unwrap().clone());
        at.then(move |p| {
            let (inner, lakes) = (inner.clone(), lakes.clone());
            async move {
                let p = p?;
                if lakes.iter().any(|l| p.as_ref().starts_with(l.as_str())) {
                    return Err(Error::PermissionDenied { path: p.to_string(), source: "a lake's objects are deleted by Pondra alone".into() });
                }
                let one = stream::once(std::future::ready(Ok(p.clone()))).boxed();
                bridge(inner).delete_stream(one).next().await.unwrap_or(Ok(p))
            }
        }).boxed()
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        let (id, lakes) = (self.id.clone(), self.lakes.read().unwrap().clone());
        (self.bridge)(self.inner.clone()).list(prefix).inspect(move |m| m.iter().for_each(|m| saw(&id, &lakes, m))).boxed() // (files outside the lake)
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        let r = (self.bridge)(self.inner.clone()).list_with_delimiter(prefix).await?;
        r.objects.iter().for_each(|m| self.saw(m));
        Ok(r)
    }
    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> Result<()> { unsupported() }
}

/// A file of the SSD tier being written (`Disk::writer`). Dropped before `done`, its temporary file goes.
pub struct DiskWrite {
    disk: Arc<Disk>,
    key: String,
    tmp: PathBuf,
    file: Option<std::fs::File>,
    len: u64,
}

/// Are these two the same start of the machine (`Machine::boot`): its id, or its time, which a corrected clock moves a little?
fn same_start(a: &str, b: &str) -> bool { a == b || a.parse::<i64>().ok().zip(b.parse::<i64>().ok()).is_some_and(|(a, b)| a.abs_diff(b) <= 10) }

impl DiskWrite {
    /// More of the file. One that fails leaves the tier without it.
    pub fn write(&mut self, bytes: &[u8]) {
        use std::io::Write;
        if let Some(file) = &mut self.file {
            match file.write_all(bytes) {
                Ok(()) => self.len += bytes.len() as u64,
                Err(_) => self.file = None,
            }
        }
    }

    /// The file whole: in the tier under its key, and counted.
    pub fn done(mut self) {
        if self.file.take().is_some() && std::fs::rename(&self.tmp, self.disk.dir.join(&self.key)).is_ok() {
            self.disk.index_put(self.key.clone(), self.len);
        }
    }
}

impl Drop for DiskWrite {
    fn drop(&mut self) {
        std::fs::remove_file(&self.tmp).ok(); // (once it is in place, there is none)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A name that a table published again takes again is never read from memory or disk: its new file is the bucket's alone.
    #[test]
    fn a_name_that_is_written_again_is_not_kept() {
        for path in ["data/t/_delta_log/00000000000000000000.json", "data/t/_delta_log/00000000000000000010.checkpoint.parquet", "data/t/metadata/v3.metadata.json", "data/t/metadata/version-hint.text"] {
            assert!(renewed(path), "{path}");
        }
        for path in ["data/t/0193-a.parquet", "data/t/metadata/snap-1-0193.avro", "data/t/metadata/00003-0193.metadata.json", "data/_delta_log.parquet"] {
            assert!(!renewed(path), "{path}");
        }
    }

    #[test]
    fn the_tier_takes_the_disks_room_up_to_80_percent_and_yields_it_to_spills() {
        const GB: u64 = 1 << 30;
        assert_eq!(tier_most(None, 0, 375 * GB, 375 * GB), 300 * GB, "an empty disk: all but a fifth");
        assert_eq!(tier_most(Some(20 * GB), 0, 375 * GB, 375 * GB), 20 * GB, "a cap");
        assert_eq!(tier_most(None, 50 * GB, 10 * GB, 100 * GB), 40 * GB, "free below a fifth: what it holds less the shortfall");
        assert_eq!(tier_most(None, 0, 0, 375 * GB), 0, "a full disk: nothing");
        assert_eq!(tier_most(None, 0, 0, 0), 0, "no disk: nothing, no underflow");
    }

    #[test]
    fn the_tier_defaults_to_a_quarter_of_the_free_room_unless_a_server_has_its_own_folder() {
        const GB: u64 = 1 << 30;
        assert_eq!(default_tier_cap(Some((375 * GB, 375 * GB)), true, true), Some(20 * GB), "a program's own process: 20 GB at most");
        assert_eq!(default_tier_cap(Some((40 * GB, 100 * GB)), false, false), Some(10 * GB), "no folder set: a quarter of the free room");
        assert_eq!(default_tier_cap(None, false, false), Some(20 * GB), "room not readable: 20 GB");
        assert_eq!(default_tier_cap(Some((375 * GB, 375 * GB)), false, true), None, "a server with its folder: the room, up to 80%");
    }

    /// An evicted file leaves the tier by its name: the least recently used go, and no file of theirs is left in the folder.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_evicted_file_leaves_the_tier_by_its_name() {
        let dir = std::env::temp_dir().join(format!("pondra-evict-{}", uuid::Uuid::new_v4().simple()));
        let store = Arc::new(object_store::memory::InMemory::new());
        let disk = Disk::open(dir.clone(), Some(10), store, crate::node_state::NodeState::unhosted()).unwrap();
        disk.put("a", &[0; 6]);
        disk.put("b", &[1; 6]); // (past the limit: `a` goes)
        assert!(disk.get("a").is_none() && disk.get("b").is_some());
        let names: Vec<_> = std::fs::read_dir(&dir).unwrap().flatten().map(|e| e.file_name()).collect();
        assert_eq!(names, vec!["b"], "a's file is gone, and no temporary file of it is left");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// The files a loss of power may have left short are let go at the first open after it, an empty one at any; the rest, and
    /// every one after a plain restart of the node, stay. A read past a short file's end is a miss, and the file is forgotten.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn files_written_just_before_the_machine_went_down_are_let_go() {
        let dir = std::env::temp_dir().join(format!("pondra-boot-{}", uuid::Uuid::new_v4().simple()));
        let open = |boot: &str| Disk::open_in(dir.clone(), Some(1 << 20), Arc::new(object_store::memory::InMemory::new()), crate::node_state::NodeState::unhosted(), Some(boot.into())).unwrap();
        let held = |d: &Disk| ["old", "new", "empty"].map(|k| d.get(k).is_some());
        let first = open("one");
        first.put("old", &[1; 6]);
        first.put("new", &[2; 6]);
        let file = std::fs::File::options().append(true).open(dir.join("old")).unwrap();
        file.set_modified(std::time::SystemTime::now() - 2 * SETTLED).unwrap();
        std::fs::write(dir.join("empty"), []).unwrap();
        assert_eq!(held(&open("one")), [true, true, false], "the node started again: all but the empty one");
        assert_eq!(held(&open("two")), [true, false, false], "the machine did: what was settled before it");
        let again = open("two");
        again.put("new", &[3; 6]);
        assert_eq!(held(&open("two")), [true, true, false]);
        assert!(same_start("1766440000", "1766440003") && !same_start("1766440000", "1766440200") && !same_start("a1", "a2"));
        let (path, _) = again.get("old").unwrap();
        assert_eq!(again.read(path, Range { start: 9, end: 6 }).await.unwrap_err().kind(), std::io::ErrorKind::UnexpectedEof);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A range of a lake's file longer than a block, not on disk, is fetched in pieces and put together in order; one
    /// shorter as it is.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_lake_file_s_long_range_is_fetched_in_pieces() -> Result<()> {
        use object_store::ObjectStoreExt as _;
        use object_store_df::ObjectStoreExt as _;
        let inner = Arc::new(object_store::memory::InMemory::new());
        let size = 3 * BLOCK + 777;
        let data: Vec<u8> = (0..size).map(|i| (i * 7 % 253) as u8).collect();
        inner.put(&object_store::path::Path::from("lk/data/t/a.parquet"), data.clone().into()).await.unwrap();
        let store = CachedStore::new(inner, 64 << 20, None, "lk");
        let path = Path::from("lk/data/t/a.parquet");
        for r in [5..size - 3, BLOCK - 1..2 * BLOCK + 2, 0..BLOCK + 1, 0..size, 10..20] {
            assert_eq!(store.get_range(&path, r.clone()).await?, Bytes::copy_from_slice(&data[r.start as usize..r.end as usize]), "{r:?}");
        }
        Ok(())
    }

    /// Misses of one range at once fetch it once, a short range and one fetched in pieces alike: eight reads at once of a
    /// range make the bucket calls one read makes, and each gets the range's bytes. A read after them is a hit.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn misses_of_one_range_at_once_fetch_it_once() -> Result<()> {
        use object_store::ObjectStoreExt as _;
        use object_store_df::ObjectStoreExt as _;
        let size = 3 * BLOCK + 777;
        let data: Vec<u8> = (0..size).map(|i| (i * 7 % 251) as u8).collect();
        let path = Path::from("lk/data/t/a.parquet");
        // (a bucket 50 ms away, its calls counted)
        let far = || async {
            let inner = Arc::new(object_store::memory::InMemory::new());
            inner.put(&object_store::path::Path::from("lk/data/t/a.parquet"), data.clone().into()).await.unwrap();
            let slow = object_store::throttle::ThrottleConfig { wait_get_per_call: std::time::Duration::from_millis(50), ..Default::default() };
            let metrics: Arc<crate::metrics::Metrics> = Default::default();
            let counted = crate::store::counted(Arc::new(object_store::throttle::ThrottledStore::new(inner, slow)), &metrics);
            (CachedStore::new(counted, 64 << 20, None, "lk"), metrics)
        };
        let reads = |m: &crate::metrics::Metrics| m.object_reads.load(std::sync::atomic::Ordering::Relaxed);
        for r in [10..20, 5..size - 3] {
            let (alone, one) = far().await;
            alone.get_range(&path, r.clone()).await?;
            let (store, eight) = far().await;
            let got = futures::future::join_all((0..8).map(|_| store.get_range(&path, r.clone()))).await;
            assert_eq!(reads(&eight), reads(&one), "{r:?}: eight misses at once made {} calls, one alone {}", reads(&eight), reads(&one));
            for g in got {
                assert_eq!(g?, Bytes::copy_from_slice(&data[r.start as usize..r.end as usize]), "{r:?}");
            }
            store.get_range(&path, r.clone()).await?;
            assert_eq!(reads(&eight), reads(&one), "{r:?}: a read after them is a hit");
        }
        Ok(())
    }

    /// A file outside the lakes is read in blocks: ranges across blocks, within one, at the file's end, and one too small
    /// for a block, each its bytes; and once the file is gone from the bucket, ranges its blocks hold are still read, from
    /// them, though no read asked for those ranges before.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_file_outside_is_read_in_blocks_that_later_ranges_find() -> Result<()> {
        use object_store::ObjectStoreExt as _;
        use object_store_df::ObjectStoreExt as _;
        let inner = Arc::new(object_store::memory::InMemory::new());
        let size = 5 * BLOCK + 12_345;
        let data: Vec<u8> = (0..size).map(|i| (i * 31 % 251) as u8).collect();
        let at = object_store::path::Path::from("files/a.parquet");
        inner.put(&at, data.clone().into()).await.unwrap();
        let store = CachedStore::files(inner.clone());
        let listed: Vec<_> = store.list(None).collect().await; // (a statement's listing: the version its blocks are kept under)
        assert_eq!(listed.len(), 1);
        let path = Path::from("files/a.parquet");
        let want = |r: &Range<u64>| Bytes::copy_from_slice(&data[r.start as usize..r.end as usize]);
        for r in [BLOCK - 10..3 * BLOCK + 7, 0..BLOCK, 4 * BLOCK..size, 2 * BLOCK + 1..2 * BLOCK + 600_000, size - 8..size] {
            assert_eq!(store.get_range(&path, r.clone()).await?, want(&r), "{r:?}");
        }
        inner.delete(&at).await.unwrap();
        for r in [BLOCK..2 * BLOCK + 5, 3 * BLOCK + 100..3 * BLOCK + 200, 4 * BLOCK + 3..size, 0..size] {
            assert_eq!(store.get_range(&path, r.clone()).await?, want(&r), "{r:?}, from its blocks");
        }
        // A small range whose block isn't held is fetched as it is, and kept so, not as a block.
        let b = object_store::path::Path::from("files/b.parquet");
        inner.put(&b, data.clone().into()).await.unwrap();
        let _: Vec<_> = store.list(None).collect().await;
        let (path, footer) = (Path::from("files/b.parquet"), size - 8..size);
        assert_eq!(store.get_range(&path, footer.clone()).await?, want(&footer));
        inner.delete(&b).await.unwrap();
        assert_eq!(store.get_range(&path, footer.clone()).await?, want(&footer), "kept as it was read");
        assert!(store.get_range(&path, size - 9..size).await.is_err(), "no block of b was fetched");
        Ok(())
    }

    /// The sizes jemalloc gives (its `size_classes`, 16-byte quantum): a length on a class is charged as it is, one byte past
    /// it the next class, and none less than it asked for.
    #[test]
    fn a_charge_is_what_the_allocator_gives() {
        for (asked, takes) in [(0, 0), (1, 16), (16, 16), (17, 32), (128, 128), (129, 160), (256, 256), (257, 320), (512, 512), (513, 640), (4097, 5120), (65_536, 65_536), (65_537, 81_920), (1 << 20, 1 << 20), ((1 << 20) + 1, 1_310_720)] {
            assert_eq!(given(asked), takes, "{asked} asked for");
        }
        assert!((1..100_000).all(|n| given(n) >= n && given(given(n)) == given(n) && given(n) - n < n / 4 + 16));
    }

    /// A kept range holds its own bytes alone, not the buffer the client gave it out of, and is charged them, its key and
    /// its object's names: a lake's file read by a range and by a HEAD, and a file outside read by a small range and by a block.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_kept_range_holds_what_it_is_charged() -> Result<()> {
        use object_store::ObjectStoreExt as _;
        use object_store_df::ObjectStoreExt as _;
        struct Buffer(Vec<u8>, #[allow(dead_code)] Arc<()>); // (the client's: its `Arc` says whether anything still holds it)
        impl AsRef<[u8]> for Buffer {
            fn as_ref(&self) -> &[u8] { &self.0 }
        }
        let size = 2 * BLOCK as usize;
        for (name, range, head) in [("lk/data/t/a.parquet", 5..25, false), ("lk/data/t/a.parquet", 0..0, true), ("files/a.parquet", 5..25, false), ("files/a.parquet", 7..BLOCK - 7, false)] {
            let (inner, held) = (Arc::new(object_store::memory::InMemory::new()), Arc::new(()));
            let at = object_store::path::Path::from(name);
            inner.put(&at, Bytes::from_owner(Buffer(vec![7; size], held.clone())).into()).await.unwrap(); // (a range of it is a slice of it)
            let (store, path) = (CachedStore::new(inner.clone(), 64 << 20, None, "lk"), Path::from(name));
            let _: Vec<_> = store.list(None).collect().await; // (a file outside is kept under the version its listing said)
            let before = outside().held();
            match head {
                true => drop(store.head(&path).await?),
                false => assert_eq!(store.get_range(&path, range.clone()).await?, vec![7; (range.end - range.start) as usize]),
            }
            inner.delete(&at).await.unwrap();
            assert_eq!(Arc::strong_count(&held), 1, "{name} {range:?}: the buffer is let go of");
            if name.starts_with("lk/") {
                assert!(store.held() > (range.end - range.start) as usize + 2 * name.len(), "{name} {range:?}: charged {}", store.held());
                assert_eq!(store.cache.lock().unwrap().len(), 1, "{name} {range:?}: and kept");
            } else {
                assert_eq!(store.get_range(&path, range.clone()).await?.len() as u64, range.end - range.start, "{name} {range:?}: kept, with the file gone");
                assert!(outside().held() > before, "{name} {range:?}: and charged");
            }
        }
        Ok(())
    }

    /// A lake file of the test's size (`FILE` bytes), read whole through `store`.
    const FILE: u64 = 4_000;
    async fn whole(store: &CachedStore, name: &str) -> Bytes {
        use object_store_df::ObjectStoreExt as _;
        store.get_range(&Path::from(format!("lk/data/t/{name}").as_str()), 0..FILE).await.unwrap()
    }

    /// Waits (5 s at most) until `key` is on the tier; whether it came.
    async fn on_tier(disk: &Disk, key: &str) -> bool {
        for _ in 0..500 {
            if disk.get(key).is_some() {
                return true;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        false
    }

    /// A statement fills at most a quarter of the SSD tier with the files it reads for the first time (two of 4,000 bytes
    /// of 40,000); past that it reads them through, and the next read by another statement keeps one. A read with no
    /// statement fills the tier as before, and memory answers a second read of a file (counted as memory).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_statement_fills_at_most_a_quarter_of_the_tier() {
        use crate::requests::{counting, Requests};
        use object_store::ObjectStoreExt as _;
        let inner = Arc::new(object_store::memory::InMemory::new());
        for name in (0..10).map(|i| format!("f{i}.parquet")).chain(["h.parquet".to_string()]) {
            inner.put(&object_store::path::Path::from(format!("lk/data/t/{name}").as_str()), vec![1u8; FILE as usize].into()).await.unwrap();
        }
        // (the tier reads the lake's files under its own folder, as `Lake` lays it out: `data/t/…` under `lk/`)
        let disk_store: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::prefix::PrefixStore::new(inner.clone(), "lk"));
        let dir = std::env::temp_dir().join(format!("pondra-quarter-{}", uuid::Uuid::new_v4().simple()));
        let disk = Disk::open(dir.clone(), Some(40_000), disk_store, crate::node_state::NodeState::unhosted()).unwrap();
        let store = CachedStore::new(inner.clone(), 0, Some((disk.clone(), "lk".into())), "lk"); // (no memory: the tier answers)

        // H reads one file whole: its share has room, so it is kept.
        let h = Requests::within_current();
        counting(h.clone(), whole(&store, "h.parquet")).await;
        assert!(on_tier(&disk, "data/t/h.parquet").await, "a statement's first file, within its share: kept");

        // S reads ten: the decisions are made as the reads come, so once the two that fit are on the tier, no more are.
        let s = Requests::within_current();
        counting(s.clone(), async {
            for i in 0..10 {
                whole(&store, &format!("f{i}.parquet")).await;
            }
        })
        .await;
        assert!(on_tier(&disk, "data/t/f0.parquet").await && on_tier(&disk, "data/t/f1.parquet").await);
        let on: Vec<bool> = (0..10).map(|i| disk.get(&format!("data/t/f{i}.parquet")).is_some()).collect();
        assert_eq!(on, [true, true, false, false, false, false, false, false, false, false], "a quarter of the tier: two files");
        assert!(disk.get("data/t/h.parquet").is_some(), "H's file is still there");
        assert_eq!(s.counts().bucket, 10 * FILE, "every read came from the bucket");

        // S reads file 9 again: past its share, so read through, and still not kept.
        counting(s.clone(), whole(&store, "f9.parquet")).await;
        assert!(disk.get("data/t/f9.parquet").is_none(), "S's own second read does not keep it");

        // T reads file 9: S read it through, so T's read keeps it.
        let t = Requests::within_current();
        counting(t.clone(), whole(&store, "f9.parquet")).await;
        assert!(on_tier(&disk, "data/t/f9.parquet").await, "read through by S, then read by T: kept");

        // The node's own read (no statement) keeps a file as before.
        whole(&store, "f8.parquet").await;
        assert!(on_tier(&disk, "data/t/f8.parquet").await, "a read with no statement fills the tier as before");

        // Memory answers a second read (a store with memory and no tier): the first read is the bucket's, the second memory's.
        let warm = CachedStore::new(inner.clone(), 64 << 20, None, "lk");
        let m = Requests::within_current();
        counting(m.clone(), async {
            whole(&warm, "f9.parquet").await;
            whole(&warm, "f9.parquet").await;
        })
        .await;
        assert_eq!((m.counts().bucket, m.counts().memory), (FILE, FILE));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A lake file read whole once is not asked of the bucket again: a middle range, a suffix and a HEAD are cut from its bytes,
    /// and the SSD tier takes the file from that read with no request. A second store on the folder reads it from the tier.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_whole_file_read_once_is_not_asked_again() -> Result<()> {
        use object_store::ObjectStoreExt as _;
        use object_store_df::ObjectStoreExt as _;
        let inner = Arc::new(object_store::memory::InMemory::new());
        let data: Vec<u8> = (0..FILE).map(|i| (i * 13 % 251) as u8).collect();
        inner.put(&object_store::path::Path::from("lk/data/t/w.parquet"), data.clone().into()).await.unwrap();
        let metrics: Arc<crate::metrics::Metrics> = Default::default();
        let reads = |m: &crate::metrics::Metrics| m.object_reads.load(std::sync::atomic::Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("pondra-whole-{}", uuid::Uuid::new_v4().simple()));
        let open = || {
            let folder = crate::store::counted(Arc::new(object_store::prefix::PrefixStore::new(inner.clone(), "lk")), &metrics);
            Disk::open(dir.clone(), Some(1 << 20), folder, crate::node_state::NodeState::unhosted()).unwrap()
        };
        let bucket = crate::store::counted(inner.clone(), &metrics);
        let disk = open();
        let store = CachedStore::new(bucket.clone(), 64 << 20, Some((disk.clone(), "lk".into())), "lk");
        let path = Path::from("lk/data/t/w.parquet");

        assert_eq!(store.get_range(&path, 0..FILE).await?, Bytes::copy_from_slice(&data));
        assert_eq!(reads(&metrics), 1, "the whole file, one request");
        assert!(disk.get("data/t/w.parquet").is_some(), "on the tier from that read, with no request of its own");

        assert_eq!(store.get_range(&path, 100..200).await?, Bytes::copy_from_slice(&data[100..200]), "a middle range");
        let suffix = store.get_opts(&path, GetOptions { range: Some(GetRange::Suffix(50)), ..Default::default() }).await?;
        let range = suffix.range.clone();
        assert_eq!(range, FILE - 50..FILE);
        assert_eq!(own(&range, suffix.into_stream()).await?, Bytes::copy_from_slice(&data[(FILE - 50) as usize..]), "a suffix");
        let head = store.get_opts(&path, GetOptions { head: true, ..Default::default() }).await?;
        assert_eq!((head.meta.size, head.range), (FILE, 0..FILE), "a HEAD: the file's size and range");
        assert_eq!(reads(&metrics), 1, "the middle range, the suffix and the HEAD are cut from the file: no request");

        let again = CachedStore::new(bucket.clone(), 0, Some((open(), "lk".into())), "lk"); // (another store on the folder, no memory)
        assert_eq!(again.get_range(&path, 0..FILE).await?, Bytes::copy_from_slice(&data));
        assert_eq!(reads(&metrics), 1, "the tier answers the second store");
        std::fs::remove_dir_all(&dir).unwrap();
        Ok(())
    }

    /// A file that the tier has no room for is read as it is asked for and never fetched whole beside that, however often it is
    /// read: a tier of no bytes, and one smaller than the file.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_file_past_the_tiers_room_is_not_fetched_for_it() {
        use crate::requests::{counting, Requests};
        use object_store::ObjectStoreExt as _;
        use object_store_df::ObjectStoreExt as _;
        for (room, fetched) in [(0, 0), (FILE - 1, 0), (FILE * 8, 1)] {
            let inner = Arc::new(object_store::memory::InMemory::new());
            inner.put(&object_store::path::Path::from("lk/data/t/f.parquet"), vec![1u8; FILE as usize].into()).await.unwrap();
            let metrics: Arc<crate::metrics::Metrics> = Default::default();
            let folder = crate::store::counted(Arc::new(object_store::prefix::PrefixStore::new(inner.clone(), "lk")), &metrics);
            let dir = std::env::temp_dir().join(format!("pondra-room-{}", uuid::Uuid::new_v4().simple()));
            let disk = Disk::open(dir.clone(), Some(room), folder, crate::node_state::NodeState::unhosted()).unwrap();
            let store = CachedStore::new(inner, 0, Some((disk.clone(), "lk".into())), "lk");
            for _ in 0..3 {
                counting(Requests::within_current(), store.get_range(&Path::from("lk/data/t/f.parquet"), 10..20)).await.unwrap();
            }
            assert_eq!(disk.fetch_later("data/t/other.parquet".into()), room > 0);
            assert_eq!(on_tier(&disk, "data/t/f.parquet").await, fetched > 0, "a tier of {room} bytes");
            // (the other's fetch may not have asked yet as the file's ends: both run in the background)
            let (asked, expected) = (|| metrics.object_reads.load(Ordering::Relaxed), fetched + u64::from(room > 0));
            for _ in 0..500 {
                if asked() >= expected {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            assert_eq!(asked(), expected, "a tier of {room} bytes: the file's fetches, and the other's");
            std::fs::remove_dir_all(&dir).ok();
        }
    }

    /// A base's files go on the base's own SSD tier (`add_lake`'s), a lake's on its own, and a lake with no tier on neither.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_base_s_files_are_kept_on_its_own_tier() {
        use crate::requests::{counting, Requests};
        use object_store::ObjectStoreExt as _;
        async fn read(store: &CachedStore, path: &str) -> Bytes {
            use object_store_df::ObjectStoreExt as _;
            store.get_range(&Path::from(path), 0..FILE).await.unwrap()
        }
        let inner = Arc::new(object_store::memory::InMemory::new());
        for (path, byte) in [("lk/data/t/y.parquet", 3u8), ("base/data/t/x.parquet", 2), ("plain/data/t/z.parquet", 4)] {
            inner.put(&object_store::path::Path::from(path), vec![byte; FILE as usize].into()).await.unwrap();
        }
        let own_dir = std::env::temp_dir().join(format!("pondra-own-{}", uuid::Uuid::new_v4().simple()));
        let base_dir = std::env::temp_dir().join(format!("pondra-base-{}", uuid::Uuid::new_v4().simple()));
        let own_store: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::prefix::PrefixStore::new(inner.clone(), "lk"));
        let base_store: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::prefix::PrefixStore::new(inner.clone(), "base"));
        let own = Disk::open(own_dir.clone(), Some(40_000), own_store, crate::node_state::NodeState::unhosted()).unwrap();
        let base_tier = Disk::open(base_dir.clone(), Some(40_000), base_store, crate::node_state::NodeState::unhosted()).unwrap();
        let store = CachedStore::new(inner.clone(), 0, Some((own.clone(), "lk".into())), "lk"); // (no memory: the tiers answer)
        store.add_lake("base", Some(base_tier.clone()));
        store.add_lake("plain", None);

        // The base's file, read with no statement: its tier takes it, and the lake's tier does not.
        assert_eq!(&read(&store, "base/data/t/x.parquet").await[..], &vec![2u8; FILE as usize][..], "the base's bytes");
        assert!(on_tier(&base_tier, "data/t/x.parquet").await, "a base's file is kept on the base's own tier");
        assert!(own.get("data/t/x.parquet").is_none(), "not on the lake's tier");

        // The lake's own file: on its tier, not the base's.
        read(&store, "lk/data/t/y.parquet").await;
        assert!(on_tier(&own, "data/t/y.parquet").await, "a lake's file is kept on its own tier");
        assert!(base_tier.get("data/t/y.parquet").is_none(), "not on the base's tier");

        // A second read of the base's file is answered by its tier, not the bucket.
        let r = Requests::within_current();
        let again = counting(r.clone(), read(&store, "base/data/t/x.parquet")).await;
        assert_eq!(again.len(), FILE as usize);
        assert_eq!((r.counts().ssd, r.counts().bucket), (FILE, 0), "the second read is the base's tier's");

        // A lake with no tier: its bytes are right, and no tier keeps them.
        assert_eq!(&read(&store, "plain/data/t/z.parquet").await[..], &vec![4u8; FILE as usize][..], "the plain lake's bytes");
        assert!(own.get("data/t/z.parquet").is_none() && base_tier.get("data/t/z.parquet").is_none(), "a lake with no tier keeps none");
        std::fs::remove_dir_all(&own_dir).unwrap();
        std::fs::remove_dir_all(&base_dir).unwrap();
    }

    /// A fetch's temporary file is never indexed: a fresh one, which a node beside may still be writing, is kept; a stale one,
    /// left by a crashed fetch 11 minutes back, is deleted as the tier opens.
    #[test]
    fn a_fetch_s_temporary_file_is_kept_until_it_is_stale() {
        let dir = std::env::temp_dir().join(format!("pondra-tmp-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        let (fresh, stale) = (dir.join("x.tmp"), dir.join("y.tmp"));
        std::fs::write(&fresh, [0; 1]).unwrap();
        std::fs::write(&stale, [0; 1]).unwrap();
        std::fs::File::options().write(true).open(&stale).unwrap().set_modified(std::time::SystemTime::now() - std::time::Duration::from_secs(11 * 60)).unwrap();
        let store = Arc::new(object_store::memory::InMemory::new());
        let disk = Disk::open(dir.clone(), Some(10), store, crate::node_state::NodeState::unhosted()).unwrap();
        assert!(fresh.exists(), "a fresh one is kept");
        assert!(disk.get("x.tmp").is_none(), "and it is never indexed");
        assert!(!stale.exists(), "a stale one is deleted");
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
