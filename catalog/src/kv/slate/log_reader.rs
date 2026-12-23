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
use std::sync::{Arc, OnceLock, RwLock};
use std::time::Duration;

/// Past this long since the log was listed, a file that isn't there proves nothing: half the time a file stays in the bucket.
const FRESH: Duration = Duration::from_secs(slate::LOG_KEPT.as_secs() / 2);

/// Most files one look asks for at once.
const ASK_MOST: u64 = 16;

/// Most files a listing reads at once.
const READ_AT_ONCE: usize = 16;

/// The largest snapshot a reader holds: past it, it is read by SlateDB's reader as before.
const SNAPSHOT_MOST: u64 = 16 << 20;

/// The first wait before a state is read again, and the longest (`pause_for`).
const FIRST_WAIT: Duration = Duration::from_secs(1);
const LONGEST_WAIT: Duration = Duration::from_secs(30);

/// A catalog that follows the log: its state is `at`, which a look or a listing moves on.
pub(super) struct LogReader {
    store: Store,
    folder: bool, // a folder's log is listed at every look: a listing costs nothing there
    cache_dir: Option<PathBuf>,
    at: RwLock<At>, // a write lock holds one batch at a time, and is never held across an await
    looking: tokio::sync::Mutex<Pause>, // one look at a time
    looks: OnceLock<tokio::task::AbortHandle>, // the task that looks every `poll`, which `close` stops
}

/// The state a reader holds: the catalog, the log's last file and its ETag, and when the log was last listed (begun before).
struct At {
    all: Snapshot,
    last: u64,
    tag: Option<String>,
    listed: Began,
}

/// A state that couldn't be read again: no look until `until`, and the wait after the next one.
#[derive(Default)]
struct Pause {
    until: Option<crate::clock::Instant>,
    next: Duration,
}

/// The catalog as a log-following reader holds it, looked at every `poll`. None where its state can't be had: no state
/// (`begin`). The caller opens the catalog some other way then.
pub(super) async fn open(store: Store, folder: bool, cache_dir: Option<PathBuf>, poll: Duration) -> Option<Arc<dyn Kv>> {
    let at = begin(&store, cache_dir.clone()).await.ok()??;
    let reader = Arc::new(LogReader { store, folder, cache_dir, at: RwLock::new(at), looking: tokio::sync::Mutex::new(Pause::default()), looks: OnceLock::new() });
    // (the task holds the reader weakly: it ends once the reader is dropped, and `close` stops it)
    let held = Arc::downgrade(&reader);
    let task = crate::spawns::untracked(async move {
        loop {
            tokio::time::sleep(poll).await;
            let Some(reader) = held.upgrade() else { return };
            let _ = reader.look().await; // (an error: the next look tries again)
        }
    });
    let _ = reader.looks.set(task.abort_handle());
    Some(reader as Arc<dyn Kv>)
}

/// The state a reader begins with: the newest snapshot with the log after its mark laid over it. Where there is none (or it is
/// over `SNAPSHOT_MOST`), the store's own files (`folded`) with the log after their mark. None when neither can be had.
async fn begin(store: &Store, cache_dir: Option<PathBuf>) -> Result<Option<At>, Error> {
    let listed = Began::now(); // (begun before any request: what the listing says is no older than this)
    let from_snapshot = snapshot::read(store, slate::log_files(store, None), |files, mark| slate::log_after(store.clone(), files, mark, false), SNAPSHOT_MOST).await;
    if let Some((_, _, all, log)) = from_snapshot {
        return Ok(Some(At { all: Snapshot::new(copied(all)), last: log.last, tag: log.tag, listed }));
    }
    // (in a task of its own: a look may be cut short, and SlateDB's reader dropped midway through its open polls for ever)
    let whole = {
        let store = store.clone();
        crate::spawns::untracked(async move { slate::folded(&store, cache_dir).await })
    };
    let Some((all, mark)) = whole.await.map_err(|e| Error::new(false, e))?? else { return Ok(None) };
    let Some(log) = slate::log_after(store.clone(), slate::log_files(store, None).await?, mark, false).await? else { return Ok(None) };
    let mut all = Snapshot::new(copied(all));
    all.lay(log.changes);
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

impl LogReader {
    /// A look: the log's next files are asked for, or, once the log's listing is older than `FRESH` (or in a folder), the log is
    /// listed. One look at a time; none while a state that couldn't be read is waited for.
    async fn look(&self) -> Result<(), Error> {
        let mut pause = self.looking.lock().await;
        if pause.until.is_some_and(|until| crate::clock::now() < until) {
            return Ok(());
        }
        if self.folder || self.listed_age() >= FRESH {
            return self.list(&mut pause).await;
        }
        let mut ask: u64 = 1;
        loop {
            let last = self.at.read().unwrap().last;
            let want: Vec<Option<(Bytes, Option<String>)>> = futures::stream::iter(last + 1..=last + ask).map(|id| self.fetch(id)).buffered(ask as usize).try_collect().await?;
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
            if !self.apply(found, None).await? {
                self.again(&mut pause, false).await;
                return Ok(());
            }
            if missed {
                // (not there: that proves the log has no next file only while its listing is fresh)
                return match self.listed_age() < FRESH {
                    true => Ok(()),
                    false => self.list(&mut pause).await,
                };
            }
            ask = (ask * 2).min(ASK_MOST);
        }
    }

    /// Lists the log from the last file held, and reads what came after it. The listing must start with that file, as the same
    /// file (its ETag), and run on by one number: else the state is read again (`again`, which replaces it only if the log was
    /// replaced, or the state is newer). `listed` moves to this listing's start once what it lists is held.
    async fn list(&self, pause: &mut Pause) -> Result<(), Error> {
        let now = Began::now();
        let (last, tag) = {
            let at = self.at.read().unwrap();
            (at.last, at.tag.clone())
        };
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
            self.again(pause, replaced).await;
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
                    self.again(pause, false).await;
                    return Ok(());
                }
            }
        }
        if !self.apply(found, Some(now)).await? {
            self.again(pause, false).await;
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
        at.all.lay(changes);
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
    async fn again(&self, pause: &mut Pause, replaced: bool) {
        let held = self.at.read().unwrap().last;
        match begin(&self.store, self.cache_dir.clone()).await {
            Ok(Some(new)) if replaced || new.last >= held => {
                *self.at.write().unwrap() = new;
                *pause = Pause::default();
            }
            Ok(Some(_)) => pause_for(pause, "the state the bucket gives is older than the one held"),
            Ok(None) => pause_for(pause, "the bucket gives no state to read"),
            Err(e) => pause_for(pause, &e.to_string()),
        }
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
    use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

    /// A store that counts its GETs and LISTs, and whose GETs of the paths it hides are not found (its LISTs still show them):
    /// a file the collector took between a listing and its read, or a manifest that can't be read.
    #[derive(Debug)]
    struct Counted {
        inner: InMemory,
        gets: AtomicU64,
        lists: AtomicU64,
        hidden: std::sync::Mutex<Vec<String>>, // path prefixes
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
            let path = at.to_string();
            if self.hidden.lock().unwrap().iter().any(|h| path.starts_with(h.as_str())) {
                return Err(object_store::Error::NotFound { path, source: "hidden by the test".into() });
            }
            self.inner.get_opts(at, opts).await
        }

        fn delete_stream(&self, at: BoxStream<'static, object_store::Result<Path>>) -> BoxStream<'static, object_store::Result<Path>> { self.inner.delete_stream(at) }

        fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.lists.fetch_add(1, Relaxed);
            self.inner.list(prefix)
        }

        fn list_with_offset(&self, prefix: Option<&Path>, offset: &Path) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.lists.fetch_add(1, Relaxed);
            self.inner.list_with_offset(prefix, offset)
        }

        async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> { self.inner.list_with_delimiter(prefix).await }

        async fn copy_opts(&self, from: &Path, to: &Path, opts: CopyOptions) -> object_store::Result<()> { self.inner.copy_opts(from, to, opts).await }
    }

    fn counted() -> Arc<Counted> {
        Arc::new(Counted { inner: InMemory::new(), gets: AtomicU64::new(0), lists: AtomicU64::new(0), hidden: Default::default() })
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
        let at = begin(store, None).await?.expect("a state to read");
        Ok(Arc::new(LogReader { store: store.clone(), folder: false, cache_dir: None, at: RwLock::new(at), looking: tokio::sync::Mutex::new(Pause::default()), looks: OnceLock::new() }))
    }

    /// The reader's listing is two minutes old: the next look lists the log (`FRESH`).
    fn age(r: &LogReader) { r.at.write().unwrap().listed = Began::ago(Duration::from_secs(120)); }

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

    /// A lake with no snapshot begins from the store's own files, with the log after their mark laid over, and follows on.
    #[tokio::test]
    async fn a_lake_with_no_snapshot_begins_from_the_stores_files() -> anyhow::Result<()> {
        let c = counted();
        let store: Store = c.clone();
        let w = writer(&store).await?;
        durable_now(&w, w.write(&puts(&[("a", "1")]), &[]).await?).await?;
        w.checkpoint().await?;
        durable_now(&w, w.write(&puts(&[("b", "2")]), &[]).await?).await?;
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
}
