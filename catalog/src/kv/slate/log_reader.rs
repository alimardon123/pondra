//! A reader that follows the catalog's log (ADR-106): a `--reader` node, or a node with the lake attached. It holds the catalog
//! in memory, from the newest snapshot with the log after it, and moves on by the log alone. A look asks the bucket for the
//! log's next file (one request; when it is there, for the next 2, 4 … 16 at once), and once a listing is older than `FRESH`
//! (a missing file proves nothing past it: the collector may have taken one) the log is listed from the last file held. A
//! state the log can't go on from is read again (`again`). A reader of one statement keeps its one view (`snapshot::opened`),
//! and a streamed follower keeps SlateDB's reader (`Reader`).
use super::{self as slate};
use crate::kv::snapshot::{self, Snapshot};
use crate::kv::{Error, Kv, Written};
use crate::ledger::Charged;
use crate::store::Store;
use crate::unled::Began;
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{ObjectMeta, ObjectStoreExt};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, OnceLock, RwLock, Weak};
use std::time::Duration;

/// Past this long since the log was listed, a file that isn't there proves nothing: half the time a file stays in the bucket.
const FRESH: Duration = Duration::from_secs(slate::LOG_KEPT.as_secs() / 2);

/// Most files one look asks for at once.
const ASK_MOST: u64 = 16;

/// Most files a listing reads at once.
const READ_AT_ONCE: usize = 16;

/// The largest state `begin` reads, in bytes: a snapshot's object, and the store's own files (estimated).
struct Most {
    snapshot: u64,
    files: u64,
}

/// As a lake is opened: past both, SlateDB's reader reads it as before. (Small in the tests, which grow a lake past it.)
const AT_OPEN: Most = if cfg!(test) { Most { snapshot: 64 << 10, files: 256 << 10 } } else { Most { snapshot: 16 << 20, files: 64 << 20 } };

/// As a held state is read again: any, since one as large is in memory already, and there is no other reader to go to.
const ANY: Most = Most { snapshot: u64::MAX, files: u64::MAX };

/// The first wait before a state is read again, and the longest (`pause_for`).
const FIRST_WAIT: Duration = Duration::from_secs(1);
const LONGEST_WAIT: Duration = Duration::from_secs(30);

/// A catalog that follows the log: its state is `at`, which a look or a listing moves on.
pub(in crate::kv) struct LogReader {
    me: Weak<LogReader>, // (for `poll`'s task, which holds the reader weakly: it ends once the reader is dropped)
    store: Store,
    folder: bool, // a folder's log is listed at every look: a listing costs nothing there
    cache_dir: Option<PathBuf>,
    at: RwLock<At>, // a write lock holds one batch at a time, and is never held across an await
    looking: tokio::sync::Mutex<Looks>, // one look at a time
    begun: AtomicU64, // how many looks began (`Looks::done`)
    looks: OnceLock<tokio::task::AbortHandle>, // the task that looks every `poll`, which `close` stops
}

/// The state a reader holds: the catalog, the log's last file and its ETag, and when the log was last listed (begun before).
struct At {
    all: Snapshot,
    last: u64,
    tag: Option<String>,
    listed: Began,
}

/// What a look leaves for the next one.
#[derive(Default)]
struct Looks {
    done: u64,                              // the number of the last look that ended without an error, as `begun` counted it
    failing: Option<(Began, bool)>,         // since when every look failed, and whether the log says so already
    before: Option<(u64, Option<String>)>, // the file held before the news of the last look, to be asked for once more (`remade`)
    pause: Pause,
}

/// A state that couldn't be read again: no look until `until`, and the wait after the next one.
#[derive(Default)]
struct Pause {
    until: Option<crate::clock::Instant>,
    next: Duration,
}

/// The catalog as a log-following reader holds it, looked at every `poll`. None where its state can't be had: no state
/// (`begin`). The caller opens the catalog some other way then. An error when the bucket refuses: any other way would ask it for ever.
pub(super) async fn open(store: Store, folder: bool, cache_dir: Option<PathBuf>, poll: Duration) -> Result<Option<Arc<dyn Kv>>, Error> {
    let Some(at) = Error::unless_refused(begin(&store, cache_dir.clone(), AT_OPEN).await)? else { return Ok(None) };
    let reader = over(store, folder, cache_dir, at.all.into_all(), at.last, at.tag, at.listed);
    reader.poll(poll);
    Ok(Some(reader as Arc<dyn Kv>))
}

/// The catalog as the bucket holds it now, with its whole log however long that is (`begin`): one view, never polled.
pub(super) async fn one_view(store: Store) -> Result<Option<Arc<dyn Kv>>, Error> {
    let at = Error::unless_refused(begin(&store, None, AT_OPEN).await)?;
    Ok(at.map(|at| over(store, false, None, at.all.into_all(), at.last, at.tag, at.listed) as Arc<dyn Kv>))
}

/// A reader over a state already read (`snapshot::opened`'s, or `begin`'s): the catalog's records as `all`, its log's last file
/// `last` with its ETag `tag`, and `listed` the time the log was listed before. It has no task: `poll` starts one.
pub(in crate::kv) fn over(store: Store, folder: bool, cache_dir: Option<PathBuf>, all: BTreeMap<Vec<u8>, Bytes>, last: u64, tag: Option<String>, listed: Began) -> Arc<LogReader> {
    let at = At { all: Snapshot::new(all), last, tag, listed };
    Arc::new_cyclic(|me| LogReader { me: me.clone(), store, folder, cache_dir, at: RwLock::new(at), looking: Default::default(), begun: AtomicU64::new(0), looks: OnceLock::new() })
}

/// The state a reader begins with: the newest snapshot with the log after its mark laid over it, or, with no snapshot, the whole
/// log from its first file (`snapshot::read`). Where neither is there (or the snapshot is over `most`), the store's own files
/// (`folded`) with the log after their mark. None when none can be had. A bucket that refuses to list or to read is an error
/// at once: SlateDB's reader would ask it again for ever.
async fn begin(store: &Store, cache_dir: Option<PathBuf>, most: Most) -> Result<Option<At>, Error> {
    let listed = Began::now(); // (begun before any request: what the listing says is no older than this)
    let from_snapshot = snapshot::read(store, slate::log_files(store, None), |files, mark| slate::log_after(store.clone(), files, mark, false), most.snapshot).await?;
    if let Some((_, _, all, log)) = from_snapshot {
        return Ok(Some(At { all: Snapshot::new(copied(all)), last: log.last, tag: log.tag, listed }));
    }
    // (in a task of its own: a look may be cut short, and SlateDB's reader dropped midway through its open polls for ever)
    let whole = {
        let store = store.clone();
        crate::spawns::untracked(async move { slate::folded(&store, cache_dir, most.files).await })
    };
    let Some((all, mark)) = whole.await.map_err(|e| Error::new(false, e))?? else { return Ok(None) };
    let Some(log) = slate::log_after(store.clone(), slate::log_files(store, None).await?, mark, false).await? else { return Ok(None) };
    let mut all = Snapshot::new(copied(all));
    if all.lay(log.changes).is_none() {
        return Ok(None);
    }
    Ok(Some(At { all, last: log.last, tag: log.tag, listed }))
}

/// The values copied, each its own: a value that is a slice of a whole log file, or of a snapshot's body, would keep all of it.
fn copied(all: BTreeMap<Vec<u8>, Bytes>) -> BTreeMap<Vec<u8>, Bytes> { all.into_iter().map(|(k, v)| (k, Bytes::copy_from_slice(&v))).collect() }

/// Two files' ETags are the same, or one of them is not known. (A listing and a GET may write one ETag in two ways: Azure's
/// listing has it without the quotes, and a GET through a proxy that packs its answer calls it weak.)
fn same_tag(a: &Option<String>, b: &Option<String>) -> bool {
    let bare = |t: &str| t.trim_start_matches("W/").trim_matches('"').to_string();
    a.as_deref().zip(b.as_deref()).is_none_or(|(a, b)| bare(a) == bare(b))
}

/// Waits before a state is read again (`Pause`): `FIRST_WAIT`, then twice as long each time, up to `LONGEST_WAIT`. The log says
/// why, once, as the first wait begins.
fn pause_for(pause: &mut Pause, why: &str) {
    let first = pause.next.is_zero();
    if first {
        eprintln!("a reader of the catalog's log waits before it reads its state again: {why}");
    }
    pause.next = match first {
        true => FIRST_WAIT,
        false => (pause.next * 2).min(LONGEST_WAIT),
    };
    pause.until = Some(crate::clock::now() + pause.next);
}

impl Looks {
    /// A look failed. Once none has got through for `FRESH`, the log says so, once: what is read since is the last state held.
    fn failed(&mut self, e: &Error) {
        let (since, told) = self.failing.get_or_insert_with(|| (Began::now(), false));
        if !*told && since.age() >= FRESH {
            *told = true;
            eprintln!("a reader of the catalog's log can't read it, for {} s now, and answers from what it read before: {e}", since.age().as_secs());
        }
    }
}

impl LogReader {
    /// A look, one at a time, and none while a state that couldn't be read is waited for. Those who wait for one that runs share the
    /// next: one that began after a caller came, and ended well, is that caller's too.
    async fn look(&self) -> Result<(), Error> {
        let came = self.begun.load(SeqCst);
        let mut looks = self.looking.lock().await;
        if looks.done > came || looks.pause.until.is_some_and(|until| crate::clock::now() < until) {
            return Ok(());
        }
        let this = self.begun.fetch_add(1, SeqCst) + 1;
        let looked = self.look_now(&mut looks).await;
        match &looked {
            Ok(()) => (looks.done, looks.failing) = (this, None),
            Err(e) => looks.failed(e),
        }
        looked
    }

    /// The log's next files are asked for, or, once the log's listing is older than `FRESH` (or in a folder), the log is listed.
    async fn look_now(&self, looks: &mut Looks) -> Result<(), Error> {
        if self.folder || self.listed_age() >= FRESH {
            return self.list(looks).await;
        }
        let mut ask: u64 = 1;
        loop {
            let (last, tag) = self.end();
            let next = futures::stream::iter(last + 1..=last + ask).map(|id| self.fetch(id)).buffered(ask as usize).try_collect();
            let (want, remade): (Vec<Option<(Bytes, Option<String>)>>, bool) = tokio::try_join!(next, self.remade(&looks.before))?;
            if remade {
                self.again(looks, true).await;
                return Ok(());
            }
            looks.before = None;
            let mut found = Vec::new();
            let mut missed = false;
            for (i, got) in want.into_iter().enumerate() {
                match got {
                    Some((bytes, tag)) => found.push((last + 1 + i as u64, bytes, tag)),
                    None => {
                        missed = true;
                        break;
                    }
                }
            }
            // (a file is there past the one held: the round after this one, or the next look, asks whether that one is still the same)
            if ask == 1 && !found.is_empty() {
                looks.before = Some((last, tag));
            }
            if !self.apply(found, None).await? {
                self.again(looks, false).await;
                return Ok(());
            }
            if missed {
                // (not there: that proves the log has no next file only while its listing is fresh)
                return match self.listed_age() < FRESH {
                    true => Ok(()),
                    false => self.list(looks).await,
                };
            }
            ask = (ask * 2).min(ASK_MOST);
        }
    }

    /// Lists the log from the last file held, and reads what came after it. The listing must start with that file, as the same
    /// file (its ETag), and run on by one number: else the state is read again (`again`, which replaces it only if the log was
    /// replaced, or the state is newer). `listed` moves to this listing's start once what it lists is held.
    async fn list(&self, looks: &mut Looks) -> Result<(), Error> {
        let now = Began::now();
        let (last, tag) = self.end();
        let wal = Path::from(slate::WAL);
        let listing = match last {
            0 => self.store.list(Some(&wal)),
            _ => self.store.list_with_offset(Some(&wal), &slate::wal_path(last - 1)),
        };
        let listed: Vec<ObjectMeta> = listing.try_collect().await.map_err(|e| Error::new(false, e))?;
        let mut files: Vec<(u64, ObjectMeta)> = listed.into_iter().filter_map(|m| slate::wal_id(&m.location).map(|id| (id, m))).collect();
        files.sort_by_key(|(id, _)| *id);
        if files.is_empty() && last == 0 {
            self.apply(Vec::new(), Some(now)).await?; // (nothing was ever logged here: nothing is new)
            return Ok(());
        }
        let head = files.first().is_some_and(|(id, m)| match last {
            0 => *id == 1,
            _ => *id == last && same_tag(&m.e_tag, &tag),
        });
        let runs_on = files.windows(2).all(|w| w[1].0 == w[0].0 + 1);
        if !head || !runs_on {
            let replaced = files.is_empty() || files.first().is_some_and(|(id, m)| last > 0 && *id == last && !same_tag(&m.e_tag, &tag));
            self.again(looks, replaced).await;
            return Ok(());
        }
        // (the files after the one held, 16 at once; one gone since the listing sends the state to be read again)
        let skip = match last {
            0 => 0,
            _ => 1,
        };
        let ids: Vec<u64> = files.iter().skip(skip).map(|(id, _)| *id).collect();
        let want: Vec<Option<(Bytes, Option<String>)>> = futures::stream::iter(ids.iter().copied()).map(|id| self.fetch(id)).buffered(READ_AT_ONCE).try_collect().await?;
        let mut found = Vec::with_capacity(ids.len());
        for (id, got) in ids.into_iter().zip(want) {
            match got {
                Some((bytes, tag)) => found.push((id, bytes, tag)),
                None => {
                    self.again(looks, false).await;
                    return Ok(());
                }
            }
        }
        if !self.apply(found, Some(now)).await? {
            self.again(looks, false).await;
        }
        Ok(())
    }

    /// Lays the changes of `files` (each's number, bytes and ETag, in order) over the state, with `last` and `tag` moved to the
    /// last of them, and `listed` to `now` when given. False where they can't be laid (a merge: the state is read again). The
    /// changes are read before the lock is taken, and the batch is laid under one write lock, so a read sees all of it or none.
    async fn apply(&self, files: Vec<(u64, Bytes, Option<String>)>, now: Option<Began>) -> Result<bool, Error> {
        if files.is_empty() && now.is_none() {
            return Ok(true);
        }
        let pairs: Vec<(u64, Bytes)> = files.iter().map(|(id, bytes, _)| (*id, bytes.clone())).collect();
        let Some(changes) = slate::changes_in(&pairs).await? else { return Ok(false) };
        let mut at = self.at.write().unwrap();
        if at.all.lay(changes).is_none() {
            return Ok(false);
        }
        if let Some((id, _, tag)) = files.last() {
            at.last = *id;
            at.tag = tag.clone();
        }
        if let Some(now) = now {
            at.listed = now;
        }
        Ok(true)
    }

    /// The state is read again (`begin`), and replaces the one held when `replaced` (the log was made again in the same place),
    /// or when the new one is at the same file as the held one or after it. One that can't be had, or an older one, waits
    /// (`pause_for`); a state taken clears the wait.
    async fn again(&self, looks: &mut Looks, replaced: bool) {
        let held = self.end().0;
        match begin(&self.store, self.cache_dir.clone(), ANY).await {
            Ok(Some(new)) if replaced || new.last >= held => {
                *self.at.write().unwrap() = new;
                (looks.before, looks.pause) = (None, Pause::default());
            }
            Ok(Some(_)) => pause_for(&mut looks.pause, "the state the bucket gives is older than the one held"),
            Ok(None) => pause_for(&mut looks.pause, "the bucket gives no state to read"),
            Err(e) => pause_for(&mut looks.pause, &e.to_string()),
        }
    }

    /// Is the log's file `held`, by its number and ETag, another file now: the log was made again in the same place, and what was laid
    /// over the state after it is another lake's. (One that is gone was folded and taken: that says nothing.)
    async fn remade(&self, held: &Option<(u64, Option<String>)>) -> Result<bool, Error> {
        let Some((id, tag)) = held.as_ref().filter(|(id, _)| *id > 0) else { return Ok(false) };
        match self.store.head(&slate::wal_path(*id)).await {
            Ok(now) => Ok(!same_tag(&now.e_tag, tag)),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(e) => Err(Error::new(false, e)),
        }
    }

    /// The log's last file as the state holds it, by its number and ETag.
    fn end(&self) -> (u64, Option<String>) {
        let at = self.at.read().unwrap();
        (at.last, at.tag.clone())
    }

    /// The file `id` of the log, with its ETag, or None when it isn't there.
    async fn fetch(&self, id: u64) -> Result<Option<(Bytes, Option<String>)>, Error> {
        match self.store.get(&slate::wal_path(id)).await {
            Ok(got) => {
                let tag = got.meta.e_tag.clone();
                Ok(Some((got.bytes().await.map_err(|e| Error::new(false, e))?, tag)))
            }
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(Error::new(false, e)),
        }
    }

    /// How old the log's last listing is (`Began::age`).
    fn listed_age(&self) -> Duration { self.at.read().unwrap().listed.age() }
}

#[async_trait::async_trait]
impl Kv for LogReader {
    async fn get(&self, key: &str, _remote: bool) -> Result<Option<Bytes>, Error> { Ok(self.at.read().unwrap().all.value(key)) }

    async fn ahead(&self) -> Result<(), Error> { self.look().await }

    fn poll(&self, every: Duration) -> bool {
        // (one task, the first time: it looks every `every`, and ends once the reader is dropped or closed)
        self.looks.get_or_init(|| {
            let held = self.me.clone();
            crate::spawns::untracked(async move {
                loop {
                    tokio::time::sleep(every).await;
                    let Some(reader) = held.upgrade() else { return };
                    let _ = reader.look().await; // (an error: the next look tries again, and the log says so when none gets through, `Looks::failed`)
                }
            })
            .abort_handle()
        });
        true
    }

    async fn scan(&self, range: std::ops::Range<Vec<u8>>, _remote: bool) -> Result<BTreeMap<String, Bytes>, Error> { Ok(self.at.read().unwrap().all.scanned(range)) }

    fn is_writer(&self) -> bool { false }

    async fn write(&self, _puts: &[(String, Bytes)], _deletes: &[String]) -> Result<Arc<dyn Written>, Error> { Err(Error::new(false, "read-only node")) }

    async fn checkpoint(&self) -> Result<(), Error> { Err(Error::new(false, "read-only node")) }

    async fn close(&self) -> Result<(), Error> {
        if let Some(task) = self.looks.get() {
            task.abort();
        }
        Ok(())
    }
}

impl Charged for LogReader {
    fn held(&self) -> usize { self.at.read().unwrap().all.held() }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use crate::node_state::NodeState;
    use futures::stream::BoxStream;
    use object_store::memory::InMemory;
    use object_store::{CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult};
    use std::sync::atomic::{AtomicBool, Ordering::Relaxed};

    /// A store that counts its GETs and LISTs, and whose GETs of the paths it hides are not found (its LISTs still show them):
    /// a file the collector took between a listing and its read, or a manifest that can't be read. It can refuse every GET and LIST,
    /// as a bucket does whose credentials ran out, or every GET of the log and the manifests alone, as when they ran out once the
    /// snapshot was read; and take its time over each GET.
    #[derive(Debug)]
    struct Counted {
        inner: InMemory,
        gets: AtomicU64,
        lists: AtomicU64,
        hidden: std::sync::Mutex<Vec<String>>, // path prefixes
        refuses: AtomicBool,
        refuses_own: AtomicBool,
        slow_ms: AtomicU64,
    }

    impl Counted {
        fn refused(&self, at: Option<&Path>) -> object_store::Result<()> {
            let own = at.is_some_and(|at| ["catalog/wal/", "catalog/manifest/"].iter().any(|of| at.as_ref().starts_with(of)));
            match own && self.refuses_own.load(Relaxed) || self.refuses.load(Relaxed) {
                true => Err(object_store::Error::PermissionDenied { path: "the bucket".into(), source: "refused by the test".into() }),
                false => Ok(()),
            }
        }
    }

    impl std::fmt::Display for Counted {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "a counting test store") }
    }

    #[async_trait::async_trait]
    impl ObjectStore for Counted {
        async fn put_opts(&self, at: &Path, body: PutPayload, opts: PutOptions) -> object_store::Result<PutResult> { self.inner.put_opts(at, body, opts).await }

        async fn put_multipart_opts(&self, at: &Path, opts: PutMultipartOptions) -> object_store::Result<Box<dyn MultipartUpload>> { self.inner.put_multipart_opts(at, opts).await }

        async fn get_opts(&self, at: &Path, opts: GetOptions) -> object_store::Result<GetResult> {
            self.gets.fetch_add(1, Relaxed);
            tokio::time::sleep(Duration::from_millis(self.slow_ms.load(Relaxed))).await;
            self.refused(Some(at))?;
            let path = at.to_string();
            if self.hidden.lock().unwrap().iter().any(|h| path.starts_with(h.as_str())) {
                return Err(object_store::Error::NotFound { path, source: "hidden by the test".into() });
            }
            self.inner.get_opts(at, opts).await
        }

        fn delete_stream(&self, at: BoxStream<'static, object_store::Result<Path>>) -> BoxStream<'static, object_store::Result<Path>> { self.inner.delete_stream(at) }

        fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.lists.fetch_add(1, Relaxed);
            match self.refused(None) {
                Ok(()) => self.inner.list(prefix),
                Err(e) => futures::stream::iter([Err(e)]).boxed(),
            }
        }

        fn list_with_offset(&self, prefix: Option<&Path>, offset: &Path) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.lists.fetch_add(1, Relaxed);
            match self.refused(None) {
                Ok(()) => self.inner.list_with_offset(prefix, offset),
                Err(e) => futures::stream::iter([Err(e)]).boxed(),
            }
        }

        async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> { self.inner.list_with_delimiter(prefix).await }

        async fn copy_opts(&self, from: &Path, to: &Path, opts: CopyOptions) -> object_store::Result<()> { self.inner.copy_opts(from, to, opts).await }
    }

    fn counted() -> Arc<Counted> {
        Arc::new(Counted { inner: InMemory::new(), gets: AtomicU64::new(0), lists: AtomicU64::new(0), hidden: Default::default(), refuses: AtomicBool::new(false), refuses_own: AtomicBool::new(false), slow_ms: AtomicU64::new(0) })
    }

    fn hide(c: &Counted, prefix: &str) { c.hidden.lock().unwrap().push(prefix.to_string()); }

    fn puts(pairs: &[(&str, &str)]) -> Vec<(String, Bytes)> { pairs.iter().map(|(k, v)| (k.to_string(), Bytes::from(v.to_string()))).collect() }

    fn model(pairs: &[(&str, &str)]) -> BTreeMap<Vec<u8>, Bytes> { pairs.iter().map(|(k, v)| (k.as_bytes().to_vec(), Bytes::from(v.to_string()))).collect() }

    async fn writer(store: &Store) -> anyhow::Result<slate::Writer> { Ok(slate::Writer::open(store.clone(), "memory://t", None, false, NodeState::unhosted()).await?) }

    /// A lake whose catalog a leader wrote: `keys` committed, snapshotted at the log's last file, and closed.
    async fn leader(store: &Store, keys: &[(&str, &str)]) -> anyhow::Result<()> {
        let w = writer(store).await?;
        w.write(&puts(keys), &[]).await?.durable().await?;
        if let Some(done) = w.snapshot(1, 1).await? {
            done.await?;
        }
        w.close().await?;
        Ok(())
    }

    /// The numbers of the log's files, in order.
    async fn log_ids(store: &Store) -> Vec<u64> {
        let mut ids: Vec<u64> = store.list(Some(&Path::from(slate::WAL))).map(|m| slate::wal_id(&m.unwrap().location).unwrap()).collect().await;
        ids.sort_unstable();
        ids
    }

    /// A write's durability, asked as a commit's wait asks it (`Kv::hurry`): a staged database writes only when asked.
    async fn durable_now(kv: &dyn Kv, write: Arc<dyn Written>) -> Result<(), Error> {
        kv.hurry();
        write.durable().await
    }

    /// The whole of `kv` is `want`.
    async fn assert_model(kv: &dyn Kv, want: &BTreeMap<Vec<u8>, Bytes>) -> anyhow::Result<()> {
        let got: BTreeMap<Vec<u8>, Bytes> = kv.scan_whole(b"".to_vec()..vec![0xff]).await?.into_iter().map(|(k, v)| (k.into_bytes(), v)).collect();
        assert_eq!(&got, want);
        Ok(())
    }

    /// The reader's state as `open` begins it, with no task to look every `poll`: the tests look themselves.
    async fn follow(store: &Store) -> anyhow::Result<Arc<LogReader>> {
        let at = begin(store, None, AT_OPEN).await?.expect("a state to read");
        Ok(over(store.clone(), false, None, at.all.into_all(), at.last, at.tag, at.listed))
    }

    /// The reader's listing is `secs` old.
    fn listed_ago(r: &LogReader, secs: u64) { r.at.write().unwrap().listed = Began::ago(Duration::from_secs(secs)); }

    /// The reader's listing is two minutes old: the next look lists the log (`FRESH`).
    fn age(r: &LogReader) { listed_ago(r, 120); }

    /// The reader's requests so far: its GETs and LISTs.
    fn asked(c: &Counted) -> (u64, u64) { (c.gets.load(Relaxed), c.lists.load(Relaxed)) }

    /// A reader moves on by the log alone: each write, delete and new writer's fence and writes show after a look, and a look
    /// with nothing new is one GET and no LIST.
    #[tokio::test]
    async fn a_reader_moves_on_by_the_log_alone() -> anyhow::Result<()> {
        let c = counted();
        let store: Store = c.clone();
        leader(&store, &[("a", "1"), ("b", "2")]).await?;
        let r = follow(&store).await?;
        let mut want = model(&[("a", "1"), ("b", "2")]);
        assert_model(&*r, &want).await?;
        let w = writer(&store).await?;
        durable_now(&w, w.write(&puts(&[("c", "3")]), &[]).await?).await?;
        want.insert(b"c".to_vec(), Bytes::from_static(b"3"));
        r.look().await?;
        assert_model(&*r, &want).await?;
        durable_now(&w, w.write(&[], &["a".to_string()]).await?).await?;
        want.remove(&b"a"[..]);
        r.look().await?;
        assert_model(&*r, &want).await?;
        w.close().await?;
        // (a new writer: its fence is the next file, its writes come after)
        let w2 = writer(&store).await?;
        durable_now(&w2, w2.write(&puts(&[("d", "4")]), &[]).await?).await?;
        want.insert(b"d".to_vec(), Bytes::from_static(b"4"));
        r.look().await?;
        assert_model(&*r, &want).await?;
        let before = asked(&c);
        r.look().await?;
        assert_eq!((asked(&c).0 - before.0, asked(&c).1 - before.1), (1, 0), "nothing new: one GET, no LIST");
        w2.close().await?;
        Ok(())
    }

    /// A reader that slept reads what the collector left of the log: all of it (a), the files folded below the newest's replay
    /// point gone with the newest kept (b), a fence and a gap after the reader's last (c), a file gone between the listing and its
    /// read (d), and nothing new, which is one LIST and no GET (e). Each time the state is the newest one's.
    #[tokio::test]
    async fn a_reader_that_slept_reads_what_the_collector_left() -> anyhow::Result<()> {
        let c = counted();
        let store: Store = c.clone();
        leader(&store, &[("a", "1")]).await?;
        let r = follow(&store).await?;
        let w = writer(&store).await?;
        let mut want = model(&[("a", "1")]);
        // (a) five files, all there
        for (k, v) in [("b", "2"), ("c", "3"), ("d", "4"), ("e", "5"), ("f", "6")] {
            durable_now(&w, w.write(&puts(&[(k, v)]), &[]).await?).await?;
            want.insert(k.as_bytes().to_vec(), Bytes::from(v));
        }
        age(&r);
        r.look().await?;
        assert_model(&*r, &want).await?;
        // (b) five more, checkpointed: the first four after the reader's last are folded, and the collector takes them
        for (k, v) in [("g", "7"), ("h", "8"), ("i", "9"), ("j", "10"), ("k", "11")] {
            durable_now(&w, w.write(&puts(&[(k, v)]), &[]).await?).await?;
            want.insert(k.as_bytes().to_vec(), Bytes::from(v));
        }
        w.checkpoint().await?;
        let last = r.at.read().unwrap().last;
        for id in log_ids(&store).await.into_iter().filter(|&id| id > last).take(4) {
            store.delete(&slate::wal_path(id)).await?;
        }
        age(&r);
        r.look().await?;
        assert_model(&*r, &want).await?;
        // (c) a new writer's fence right after the reader's last, then its writes, with the first of them gone
        let last = r.at.read().unwrap().last;
        let w2 = writer(&store).await?;
        durable_now(&w2, w2.write(&puts(&[("l", "12")]), &[]).await?).await?;
        w2.checkpoint().await?;
        durable_now(&w2, w2.write(&puts(&[("m", "13")]), &[]).await?).await?;
        w2.checkpoint().await?;
        store.delete(&slate::wal_path(last + 2)).await?;
        want.insert(b"l".to_vec(), Bytes::from_static(b"12"));
        want.insert(b"m".to_vec(), Bytes::from_static(b"13"));
        age(&r);
        r.look().await?;
        assert_model(&*r, &want).await?;
        // (d) a file the listing shows, whose read finds it gone: the state is read again
        durable_now(&w2, w2.write(&puts(&[("n", "14")]), &[]).await?).await?;
        w2.checkpoint().await?;
        want.insert(b"n".to_vec(), Bytes::from_static(b"14"));
        let newest = *log_ids(&store).await.last().expect("a log file");
        hide(&c, &slate::wal_path(newest).to_string());
        age(&r);
        r.look().await?;
        assert_model(&*r, &want).await?;
        c.hidden.lock().unwrap().clear();
        // (e) nothing new: one LIST, and no GET
        let before = asked(&c);
        age(&r);
        r.look().await?;
        assert_eq!((asked(&c).0 - before.0, asked(&c).1 - before.1), (0, 1), "nothing new: one LIST, no GET");
        assert_model(&*r, &want).await?;
        w2.close().await?;
        Ok(())
    }

    /// A lake made again in the same place under a reader (every object gone, another catalog with fewer files) is read anew:
    /// the reader's last file is not in the listing past its place, which says the log was replaced.
    #[tokio::test]
    async fn a_lake_made_again_under_a_reader_is_read_anew() -> anyhow::Result<()> {
        let c = counted();
        let store: Store = c.clone();
        leader(&store, &[("a", "1")]).await?;
        let w = writer(&store).await?;
        for k in ["b", "c", "d", "e", "f", "g"] {
            durable_now(&w, w.write(&puts(&[(k, "1")]), &[]).await?).await?;
        }
        w.close().await?;
        let r = follow(&store).await?;
        let all: Vec<Path> = store.list(None).map_ok(|m| m.location).try_collect().await?;
        for at in &all {
            store.delete(at).await?;
        }
        leader(&store, &[("x", "9")]).await?;
        age(&r);
        r.look().await?;
        assert_model(&*r, &model(&[("x", "9")])).await?;
        Ok(())
    }

    /// A lake with no snapshot begins from the store's own files, with the log after their mark laid over, and follows on. Its log
    /// is laid over nothing only while it is whole from its first file; with the first file gone (a hole) that is no state, and the
    /// store's files are what it begins from.
    #[tokio::test]
    async fn a_lake_with_no_snapshot_begins_from_the_stores_files() -> anyhow::Result<()> {
        let c = counted();
        let store: Store = c.clone();
        let w = writer(&store).await?;
        durable_now(&w, w.write(&puts(&[("a", "1")]), &[]).await?).await?;
        w.checkpoint().await?;
        durable_now(&w, w.write(&puts(&[("b", "2")]), &[]).await?).await?;
        let first = *log_ids(&store).await.first().expect("the log's first file");
        store.delete(&slate::wal_path(first)).await?;
        let r = follow(&store).await?;
        assert_model(&*r, &model(&[("a", "1"), ("b", "2")])).await?;
        durable_now(&w, w.write(&puts(&[("c", "3")]), &[]).await?).await?;
        r.look().await?;
        assert_model(&*r, &model(&[("a", "1"), ("b", "2"), ("c", "3")])).await?;
        w.close().await?;
        Ok(())
    }

    /// A state that can't be read again is left as it is: a gap in the log and no manifest to read it from. What is held stays,
    /// and the looks that follow wait without asking the bucket for anything.
    #[tokio::test]
    async fn a_state_that_cant_be_read_again_is_left_as_it_is() -> anyhow::Result<()> {
        let c = counted();
        let store: Store = c.clone();
        let w = writer(&store).await?;
        durable_now(&w, w.write(&puts(&[("a", "1")]), &[]).await?).await?;
        w.checkpoint().await?;
        let r = follow(&store).await?;
        durable_now(&w, w.write(&puts(&[("b", "2")]), &[]).await?).await?;
        durable_now(&w, w.write(&puts(&[("c", "3")]), &[]).await?).await?;
        let last = r.at.read().unwrap().last;
        let gone = log_ids(&store).await.into_iter().find(|&id| id > last).expect("a file after the reader's last");
        w.close().await?;
        store.delete(&slate::wal_path(gone)).await?;
        let manifests: Vec<ObjectMeta> = store.list(Some(&Path::from("catalog/manifest"))).try_collect().await?;
        for m in manifests {
            store.delete(&m.location).await?;
        }
        age(&r);
        tokio::time::timeout(Duration::from_secs(30), r.look()).await??;
        assert_model(&*r, &model(&[("a", "1")])).await?;
        assert_eq!(r.at.read().unwrap().last, last, "the held state stays where it was");
        let before = asked(&c);
        r.look().await?;
        assert_eq!((asked(&c).0 - before.0, asked(&c).1 - before.1), (0, 0), "the look waits: nothing asked");
        Ok(())
    }
    /// "Not there" counts for half the time the collector leaves a file: a listing younger than that is asked for the next file
    /// alone, an older one is made again. News read by a GET doesn't make the listing younger: it says nothing of a file taken before.
    #[tokio::test]
    async fn a_missing_file_proves_nothing_once_the_listing_is_old() -> anyhow::Result<()> {
        assert!(FRESH * 2 <= slate::LOG_KEPT, "a file must outlive a listing that is still trusted");
        let c = counted();
        let store: Store = c.clone();
        leader(&store, &[("a", "1")]).await?;
        let r = follow(&store).await?;
        listed_ago(&r, FRESH.as_secs() - 5);
        let before = asked(&c);
        r.look().await?;
        assert_eq!((asked(&c).0 - before.0, asked(&c).1 - before.1), (1, 0), "a young listing: one GET, no LIST");
        let w = writer(&store).await?;
        durable_now(&w, w.write(&puts(&[("b", "2")]), &[]).await?).await?;
        r.look().await?;
        assert_model(&*r, &model(&[("a", "1"), ("b", "2")])).await?;
        assert!(r.listed_age() >= FRESH - Duration::from_secs(5), "news by a GET leaves the listing as old as it was");
        listed_ago(&r, slate::LOG_KEPT.as_secs() / 2 + 1);
        let before = asked(&c);
        r.look().await?;
        assert_eq!((asked(&c).0 - before.0, asked(&c).1 - before.1), (0, 1), "an old one: one LIST, no GET");
        w.close().await?;
        Ok(())
    }

    /// Those who look while a look runs share the next one: 32 at once ask the bucket twice, not 32 times, and each sees what was in
    /// the log when it came.
    #[tokio::test]
    async fn looks_that_wait_share_one() -> anyhow::Result<()> {
        let c = counted();
        let store: Store = c.clone();
        leader(&store, &[("a", "1")]).await?;
        let r = follow(&store).await?;
        c.slow_ms.store(20, Relaxed);
        let before = asked(&c);
        futures::future::try_join_all((0..32).map(|_| r.look())).await?;
        assert_eq!((asked(&c).0 - before.0, asked(&c).1 - before.1), (2, 0), "one that runs, and one for all who came meanwhile");
        // (a commit that is in when the caller comes, while a look that began before it still runs, shows once the caller's look ends)
        let w = writer(&store).await?;
        let late = async {
            tokio::time::sleep(Duration::from_millis(5)).await;
            durable_now(&w, w.write(&puts(&[("b", "2")]), &[]).await?).await?;
            r.look().await?;
            assert_model(&*r, &model(&[("a", "1"), ("b", "2")])).await
        };
        let (first, late) = tokio::join!(r.look(), late);
        first?;
        late?;
        w.close().await?;
        Ok(())
    }

    /// A lake that grew past what a reader takes on at its open (`AT_OPEN`) is read again whole when the reader loses its place in the
    /// log, from its snapshot and, with none, from the store's own files: it never stays on the state it held.
    #[tokio::test]
    async fn a_lake_that_grew_past_the_limits_is_still_read_again() -> anyhow::Result<()> {
        for snapshotted in [true, false] {
            let c = counted();
            let store: Store = c.clone();
            leader(&store, &[("a", "1")]).await?;
            let r = follow(&store).await?;
            let w = writer(&store).await?;
            // (values that don't pack: 640 KB of them, in the snapshot too)
            let mut x = 88172645463325252u64;
            let mut value = || -> Bytes {
                let noise = |_| {
                    x ^= x << 13;
                    x ^= x >> 7;
                    x ^= x << 17;
                    x.to_le_bytes()
                };
                (0..2048).flat_map(noise).collect::<Vec<u8>>().into()
            };
            let mut want = model(&[("a", "1")]);
            for i in 0..40 {
                let (k, v) = (format!("k{i:02}"), value());
                w.write(&[(k.clone(), v.clone())], &[]).await?;
                want.insert(k.into_bytes(), v);
            }
            w.checkpoint().await?;
            durable_now(&w, w.write(&puts(&[("z", "26")]), &[]).await?).await?;
            want.insert(b"z".to_vec(), Bytes::from_static(b"26"));
            match snapshotted {
                true => {
                    w.snapshot(2, 2).await?.expect("a snapshot").await?;
                }
                false => {
                    for (name, _) in snapshot_names(&store).await? {
                        store.delete(&name).await?;
                    }
                }
            }
            assert!(begin(&store, None, AT_OPEN).await?.is_none(), "too large to begin with: SlateDB's reader reads it");
            // (its last file is gone, as the collector takes it from under a reader that slept)
            store.delete(&slate::wal_path(r.end().0)).await?;
            age(&r);
            r.look().await?;
            assert_model(&*r, &want).await?;
            w.close().await?;
        }
        Ok(())
    }

    /// The snapshots' objects.
    async fn snapshot_names(store: &Store) -> anyhow::Result<Vec<(Path, u64)>> { Ok(store.list(Some(&Path::from(snapshot::DIR))).map_ok(|m| (m.location, m.size)).try_collect().await?) }

    /// A lake made again in the same place, whose new log runs past the reader's last file while its listing is young, is read anew: the
    /// next file is there, but the one before it isn't the file the reader read.
    #[tokio::test]
    async fn a_lake_made_again_with_a_longer_log_is_read_anew() -> anyhow::Result<()> {
        let c = counted();
        let store: Store = c.clone();
        leader(&store, &[("a", "1"), ("old", "1")]).await?;
        let r = follow(&store).await?;
        let last = r.end().0;
        let all: Vec<Path> = store.list(None).map_ok(|m| m.location).try_collect().await?;
        for at in &all {
            store.delete(at).await?;
        }
        leader(&store, &[("a", "2")]).await?;
        let w = writer(&store).await?;
        let mut want = model(&[("a", "2")]);
        for i in 0..last + 2 {
            let k = format!("n{i}");
            durable_now(&w, w.write(&puts(&[(&k, "1")]), &[]).await?).await?;
            want.insert(k.into_bytes(), Bytes::from_static(b"1"));
        }
        assert!(*log_ids(&store).await.last().unwrap() > last && r.listed_age() < FRESH);
        r.look().await?;
        assert_model(&*r, &want).await?;
        w.close().await?;
        Ok(())
    }

    /// A bucket that refuses (credentials that ran out): no state to begin with, said at once and with nothing left behind that asks
    /// again; a reader that holds one keeps it, says so once when no look has got through for `FRESH`, and goes on once it is let in.
    #[tokio::test]
    async fn a_bucket_that_refuses_is_said_once_and_asked_no_more_than_that() -> anyhow::Result<()> {
        let c = counted();
        let store: Store = c.clone();
        leader(&store, &[("a", "1")]).await?;
        let r = follow(&store).await?;
        c.refuses.store(true, Relaxed);
        let before = asked(&c);
        assert!(begin(&store, None, AT_OPEN).await.is_err());
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(asked(&c).0 == before.0 && asked(&c).1 - before.1 <= 2, "the two listings at most, and no store opened that tries for ever");
        let told = |r: &LogReader| r.looking.try_lock().unwrap().failing.as_ref().map(|(_, told)| *told);
        assert!(r.look().await.is_err());
        assert_eq!(told(&r), Some(false), "one failed look is no news");
        r.looking.try_lock().unwrap().failing = Some((Began::ago(FRESH), false));
        assert!(r.look().await.is_err());
        assert_eq!(told(&r), Some(true), "none got through for that long: said");
        assert_model(&*r, &model(&[("a", "1")])).await?;
        c.refuses.store(false, Relaxed);
        r.look().await?;
        assert_eq!(told(&r), None);
        Ok(())
    }

    /// A bucket that answers a listing and the snapshot, then refuses all else (its credentials ran out just then): the look says so at once
    /// and holds nothing. SlateDB's reader isn't opened for it, which would ask for the manifest again for ever.
    #[tokio::test]
    async fn a_log_file_the_bucket_refuses_is_said_at_once() -> anyhow::Result<()> {
        let c = counted();
        let store: Store = c.clone();
        leader(&store, &[("a", "1")]).await?;
        let w = writer(&store).await?;
        durable_now(&w, w.write(&puts(&[("b", "2")]), &[]).await?).await?;
        c.refuses_own.store(true, Relaxed);
        let begun = tokio::time::timeout(Duration::from_secs(20), begin(&store, None, AT_OPEN)).await;
        assert!(begun.expect("an answer").is_err(), "the bucket's refusal, said");
        // (a reader's open, as a node makes it, whatever the bucket refuses: the log and the manifests, or all)
        for all in [false, true] {
            c.refuses.store(all, Relaxed);
            for poll in [crate::store::READER_POLL, crate::store::READER_ONE_SNAPSHOT] {
                let opened = tokio::time::timeout(Duration::from_secs(20), slate::open_reader(store.clone(), false, false, None, poll)).await;
                assert!(opened.expect("an answer").is_err(), "all refused: {all}, a look every {poll:?}: said by the open too");
            }
        }
        c.refuses.store(false, Relaxed);
        c.refuses_own.store(false, Relaxed);
        let r = follow(&store).await?;
        assert_model(&*r, &model(&[("a", "1"), ("b", "2")])).await?;
        w.close().await?;
        Ok(())
    }

    /// The snapshot's reader has no task: it moves on by `ahead` and by nothing else, and once `poll` starts its task, by itself too.
    /// A lake with no snapshot whose log doesn't start at file 1 has no state to open from, so SlateDB's reader opens it, once: a
    /// reader that polls nothing (`poll` false), for the store's own open and two listings more (the snapshot's and the log's).
    #[tokio::test]
    async fn the_snapshots_reader_moves_on_by_ahead_and_by_its_task_once_polled() -> anyhow::Result<()> {
        let c = counted();
        let store: Store = c.clone();
        leader(&store, &[("a", "1")]).await?;
        let r = snapshot::opened(&store, false, None).await?.expect("the snapshot, and the log after it");
        let w = writer(&store).await?;
        durable_now(&w, w.write(&puts(&[("b", "2")]), &[]).await?).await?;
        assert_model(&*r, &model(&[("a", "1")])).await?;
        r.ahead().await?;
        assert_model(&*r, &model(&[("a", "1"), ("b", "2")])).await?;
        assert!(r.poll(Duration::from_millis(10)), "a log reader is polled");
        durable_now(&w, w.write(&puts(&[("c", "3")]), &[]).await?).await?;
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_model(&*r, &model(&[("a", "1"), ("b", "2"), ("c", "3")])).await?;
        w.close().await?;
        // (a log that lost its first file: no state, so the store's reader opens it, and nothing else does)
        let c2 = counted();
        let s2: Store = c2.clone();
        let w2 = writer(&s2).await?;
        durable_now(&w2, w2.write(&puts(&[("a", "1")]), &[]).await?).await?;
        w2.checkpoint().await?; // (in the store's files)
        w2.close().await?;
        s2.delete(&slate::wal_path(1)).await?;
        assert!(snapshot::opened(&s2, false, None).await?.is_none(), "a log without its first file has no state to open from");
        let before = asked(&c2);
        let direct = slate::Reader::open(s2.clone(), false, None, crate::store::READER_ONE_SNAPSHOT).await?;
        let direct_asks = (asked(&c2).0 - before.0, asked(&c2).1 - before.1);
        direct.close().await?;
        let before = asked(&c2);
        let kv = slate::open_reader(s2.clone(), false, false, None, crate::store::READER_ONE_SNAPSHOT).await?;
        let asks = (asked(&c2).0 - before.0, asked(&c2).1 - before.1);
        assert!(!kv.poll(Duration::from_secs(1)), "SlateDB's reader that doesn't stream polls nothing: it is the store's own reader");
        assert_model(&*kv, &model(&[("a", "1")])).await?;
        assert_eq!(asks, (direct_asks.0, direct_asks.1 + 2), "the store's reader opened once, after the snapshot's and the log's listings found no state");
        kv.close().await?;
        Ok(())
    }
}
